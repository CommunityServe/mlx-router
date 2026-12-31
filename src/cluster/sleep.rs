//! Coordinated idle sleep and Wake-on-LAN controller for cluster worker nodes.
//! Keeps the router host awake (`S1` in `tp1`) while sleeping idle worker Studios (`S2`–`S4`) after `idle_timeout_s`.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::net::{TcpStream, UdpSocket};
use tokio::process::Command;
use tokio::sync::{watch, Notify};

use crate::cluster::layout::{read_sleep_marker, remove_sleep_marker, write_sleep_marker_ts};
use crate::types::{unix_now_s, BackendSpec, IdleSleepConfig, IdleSleepNodeConfig};
use crate::util::{emit_structured_log, lock_unpoisoned, safe_duration_secs};

const DEFAULT_SLEEP_CMD: &str = "nohup sh -c 'sleep 1; sudo -n pmset sleepnow' >/dev/null 2>&1 </dev/null &";
const DEFAULT_WAKE_PROMOTE_CMD: &str = "/usr/bin/caffeinate -u -t 2";
const SSH_SLEEP_TIMEOUT: Duration = Duration::from_secs(10);
const SSH_WAKE_PROMOTE_TIMEOUT: Duration = Duration::from_secs(10);
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(100);
const WAKE_RETRY_INTERVAL: Duration = Duration::from_secs(2);
const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_millis(1500);
const TCP_NUDGE_TIMEOUT: Duration = Duration::from_millis(800);
const TCP_NUDGE_EVERY_ATTEMPTS: u32 = 5;
const FAILED_SLEEP_BACKOFF_S: f64 = 60.0;
const WAKE_FAILED_BACKOFF_BASE_S: f64 = 30.0;
const WAKE_FAILED_BACKOFF_MAX_S: f64 = 300.0;
/// Minimum seconds after SSH sleep return before an unbroken healthy probe confirms Awake (measured ~12–16 s on M5 Ultra).
pub const SLEEP_SETTLE_GRACE_S: f64 = 20.0;

pub type SleepClock = Arc<dyn Fn() -> f64 + Send + Sync>;

/// Parse a 6-octet MAC (`:` or `-` delimited), rejecting all-0 and broadcast (`ff:..:ff`).
pub fn parse_mac(raw: &str) -> Result<[u8; 6], String> {
    let s = raw.trim();
    let sep = [':', '-'].into_iter().find(|&c| s.contains(c))
        .ok_or_else(|| format!("invalid MAC address {raw:?}: expected 6 hex octets"))?;
    let parts: Vec<&str> = s.split(sep).collect();
    if parts.len() != 6 { return Err(format!("invalid MAC address {raw:?}: expected 6 hex octets")); }
    let mut bytes = [0u8; 6];
    for (slot, part) in bytes.iter_mut().zip(parts) {
        if part.len() != 2 || !part.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("invalid MAC address {raw:?}: bad octet {part:?}"));
        }
        *slot = u8::from_str_radix(part, 16).expect("2 hex digits");
    }
    if bytes == [0; 6] || bytes == [0xff; 6] {
        return Err(format!("invalid MAC address {raw:?}: all-zero or broadcast MAC not allowed"));
    }
    Ok(bytes)
}

/// Build a 102-byte Wake-on-LAN Magic Packet (`6 x 0xFF` + `16 x MAC`).
pub fn build_magic_packet(mac: [u8; 6]) -> [u8; 102] {
    let mut pkt = [0xff; 102];
    pkt[6..].as_chunks_mut::<6>().0.fill(mac);
    pkt
}

#[derive(Debug, Clone)]
pub struct SleepNodeTarget {
    pub backend: BackendSpec,
    pub lan_ip: IpAddr,
    pub macs: Vec<[u8; 6]>,
    pub ssh_host: String,
    pub wake_port: u16,
}

impl SleepNodeTarget {
    pub fn from_config(backend: BackendSpec, cfg: &IdleSleepNodeConfig) -> Result<Self, String> {
        let lan_ip = cfg.lan_ip.trim().parse().map_err(|e| format!("invalid lan_ip {:?}: {e}", cfg.lan_ip))?;
        let mut macs = vec![parse_mac(&cfg.mac)?];
        for alt in &cfg.alt_macs { let m = parse_mac(alt)?; if !macs.contains(&m) { macs.push(m); } }
        let ssh_host = cfg.ssh_host.as_deref().map(str::trim).filter(|s| !s.is_empty()).unwrap_or(cfg.lan_ip.trim()).into();
        Ok(Self { backend, lan_ip, macs, ssh_host, wake_port: cfg.wake_port })
    }
}

#[derive(Debug, Clone)]
pub struct SleepSendError { pub public: String, pub detail: String, pub indeterminate: bool }

#[async_trait]
pub trait SleepTransport: Send + Sync {
    async fn send_sleep(&self, node: &SleepNodeTarget) -> Result<(), SleepSendError>;
    async fn send_wake(&self, node: &SleepNodeTarget, broadcast: Option<Ipv4Addr>, nudge_tcp: bool) -> Result<(), String>;
    /// Promote a WoL-woken node from macOS DarkWake to FullWake so `pmset sleep 0` keeps it awake.
    async fn promote_wake(&self, node: &SleepNodeTarget) -> Result<(), String>;
    async fn probe_health(&self, backend: &BackendSpec) -> bool;
}

#[derive(Debug, Default)]
pub struct SystemSleepTransport;

fn ssh_cmd(host: &str, remote_cmd: &str) -> Command {
    let mut cmd = Command::new("ssh");
    cmd.args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=yes", "-o", "ForwardAgent=no", "--", host, remote_cmd]).kill_on_drop(true);
    cmd
}

/// Never raw-connect+drop TCP port 22: OpenSSH 9.8+/10.5 enables `PerSourcePenalties`
/// (`noauth` -> up to 600s IP ban), which resets subsequent `promote_wake` SSH handshakes.
fn should_tcp_nudge(nudge_tcp: bool, wake_port: u16) -> bool {
    nudge_tcp && wake_port != 22
}

#[async_trait]
impl SleepTransport for SystemSleepTransport {
    async fn send_sleep(&self, node: &SleepNodeTarget) -> Result<(), SleepSendError> {
        let mut cmd = ssh_cmd(&node.ssh_host, DEFAULT_SLEEP_CMD);
        let fail = |public: String, detail: String, indeterminate| Err(SleepSendError { public, detail, indeterminate });
        let out = match tokio::time::timeout(SSH_SLEEP_TIMEOUT, cmd.output()).await {
            Ok(Ok(o)) if o.status.success() => return Ok(()),
            Ok(Ok(o)) => o,
            Ok(Err(e)) => return fail("ssh sleep spawn failed".into(), format!("ssh spawn {}: {e}", node.ssh_host), false),
            Err(_) => return fail("ssh sleep timed out".into(), format!("ssh sleep timed out on {}", node.ssh_host), true),
        };
        let code = out.status.code();
        let pub_msg = code.map_or_else(|| "ssh sleep terminated by signal".into(), |c| format!("ssh sleep failed (exit {c})"));
        fail(pub_msg, format!("ssh sleep {} (exit {code:?}): {}", node.ssh_host, String::from_utf8_lossy(&out.stderr).trim()), matches!(code, None | Some(255)))
    }

    async fn send_wake(&self, node: &SleepNodeTarget, broadcast: Option<Ipv4Addr>, nudge_tcp: bool) -> Result<(), String> {
        let sock = UdpSocket::bind("0.0.0.0:0").await.map_err(|e| format!("wol udp bind failed: {e}"))?;
        let _ = sock.set_broadcast(true);
        let mut dsts = vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), 9), SocketAddr::new(node.lan_ip, 9), SocketAddr::new(node.lan_ip, 7)];
        if let Some(b) = broadcast { dsts.extend([SocketAddr::new(IpAddr::V4(b), 9), SocketAddr::new(IpAddr::V4(b), 7)]); }
        let (mut sent, mut last_err) = (false, None);
        for &mac in &node.macs {
            let pkt = build_magic_packet(mac);
            for &dst in &dsts { match sock.send_to(&pkt, dst).await { Ok(_) => sent = true, Err(e) => last_err = Some(e.to_string()) } }
        }
        if should_tcp_nudge(nudge_tcp, node.wake_port) {
            let _ = tokio::time::timeout(TCP_NUDGE_TIMEOUT, TcpStream::connect(SocketAddr::new(node.lan_ip, node.wake_port))).await;
        }
        if sent { Ok(()) } else { Err(last_err.unwrap_or_else(|| "failed to send WoL magic packet".into())) }
    }

    async fn promote_wake(&self, node: &SleepNodeTarget) -> Result<(), String> {
        let mut cmd = ssh_cmd(&node.ssh_host, DEFAULT_WAKE_PROMOTE_CMD);
        match tokio::time::timeout(SSH_WAKE_PROMOTE_TIMEOUT, cmd.output()).await {
            Ok(Ok(o)) if o.status.success() => Ok(()),
            Ok(Ok(o)) => Err(format!("ssh wake promote {} (exit {:?}): {}", node.ssh_host, o.status.code(), String::from_utf8_lossy(&o.stderr).trim())),
            Ok(Err(e)) => Err(format!("ssh wake promote spawn {}: {e}", node.ssh_host)),
            Err(_) => Err(format!("ssh wake promote timed out on {}", node.ssh_host)),
        }
    }

    async fn probe_health(&self, backend: &BackendSpec) -> bool { crate::router::probe_health(backend, HEALTH_PROBE_TIMEOUT).await.is_ok() }
}

pub trait SleepHost: Send + Sync {
    fn cluster_busy(&self) -> bool;
    fn node_blocker(&self, backend_name: &str, box_name: &str) -> Option<&'static str>;
    fn is_in_tp1_idle(&self, backend_name: &str) -> bool;
    fn other_serving_backends(&self, excluding: &str) -> Vec<String>;
    fn wake_switcher(&self);
    fn set_backend_sleeping(&self, backend_name: &str, sleeping: bool);
    /// True when an operator `borrow.*` or `drain.*` marker owns the backend (independent of sleep).
    fn is_operator_drained(&self, backend_name: &str) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum NodePhase { #[default] Awake, Draining, Dispatching, Sleeping, Waking, WakeFailed }

impl NodePhase {
    fn as_str(self) -> &'static str {
        match self {
            Self::Awake => "awake", Self::Draining => "draining", Self::Dispatching => "dispatching",
            Self::Sleeping => "sleeping", Self::Waking => "waking", Self::WakeFailed => "wake_failed",
        }
    }
    fn is_barred(self) -> bool { self != Self::Awake }
    fn is_sleeping_or_waking(self) -> bool {
        matches!(self, Self::Dispatching | Self::Sleeping | Self::Waking | Self::WakeFailed)
    }
}

#[derive(Debug, Default)]
struct NodeState {
    phase: NodePhase,
    since: Option<f64>,
    idle_since: Option<f64>,
    generation: u64,
    ssh_in_flight: bool,
    sleep_dispatched_at: Option<f64>,
    retry_after: Option<f64>,
    wake_fail_streak: u32,
    wake_force_wol: bool,
    last_error: Option<String>,
    wake_done: Arc<Notify>,
}

impl NodeState {
    fn enter(&mut self, phase: NodePhase, now: f64, err: Option<String>) {
        self.phase = phase;
        self.since = Some(now);
        self.last_error = err;
    }
    fn clear_awake(&mut self, err: Option<String>) {
        self.phase = NodePhase::Awake;
        self.since = None;
        self.sleep_dispatched_at = None;
        self.retry_after = None;
        self.wake_fail_streak = 0;
        self.wake_force_wol = false;
        self.last_error = err;
    }
}

#[derive(Default)]
struct SleepState {
    nodes: BTreeMap<String, NodeState>,
    sleeps_total: u64,
    wakes_total: u64,
    wake_failures: u64,
}

impl SleepState {
    fn has_awake_other(&self, others: &[String]) -> bool {
        others.iter().any(|o| self.nodes.get(o).is_none_or(|st| !st.phase.is_barred()))
    }
    fn reset_idle_timers(&mut self) {
        for st in self.nodes.values_mut() { st.idle_since = None; }
    }
}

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
    state: Mutex<SleepState>,
}

impl IdleSleepController {
    pub fn new(
        cfg: IdleSleepConfig, layout_dir: PathBuf, backends: &[BackendSpec],
        host: Arc<dyn SleepHost>, transport: Arc<dyn SleepTransport>,
    ) -> Result<Arc<Self>, String> {
        let broadcast_addr = cfg.broadcast_addr.as_deref()
            .map(|r| r.trim().parse::<Ipv4Addr>().map_err(|e| format!("invalid broadcast_addr {r:?}: {e}")))
            .transpose()?;
        let (mut targets, mut nodes) = (BTreeMap::new(), BTreeMap::new());
        for (name, node_cfg) in &cfg.nodes {
            let backend = backends.iter().find(|b| b.name == *name)
                .ok_or_else(|| format!("cluster.idle_sleep.nodes.{name} does not match any configured backend"))?;
            targets.insert(name.clone(), SleepNodeTarget::from_config(backend.clone(), node_cfg)?);
            nodes.insert(name.clone(), NodeState::default());
        }
        Ok(Arc::new(Self {
            cfg, layout_dir, targets, broadcast_addr, host, transport,
            clock: Arc::new(unix_now_s), sleep_settle_s: SLEEP_SETTLE_GRACE_S, wake_retry_interval: WAKE_RETRY_INTERVAL,
            state: Mutex::new(SleepState { nodes, ..Default::default() }),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, SleepState> { lock_unpoisoned(&self.state) }
    fn in_phase(&self, name: &str, gen: u64, phase: NodePhase) -> bool {
        self.lock().nodes.get(name).is_some_and(|st| st.generation == gen && st.phase == phase)
    }
    fn restore_awake(&self, name: &str) { remove_sleep_marker(&self.layout_dir, name); self.host.wake_switcher(); }
    fn write_marker_checked(&self, name: &str, ts: f64) {
        let _ = write_sleep_marker_ts(&self.layout_dir, name, ts);
        if self.lock().nodes.get(name).is_some_and(|st| st.phase == NodePhase::Awake) { remove_sleep_marker(&self.layout_dir, name); }
    }
    pub fn enabled(&self) -> bool { self.cfg.enabled && !self.targets.is_empty() }
    pub fn is_barred(&self, name: &str) -> bool { self.enabled() && self.lock().nodes.get(name).is_some_and(|st| st.phase.is_barred()) }
    /// True once a node is past `Draining` (no longer expected to answer TB5 health/mode/metrics probes).
    pub fn is_sleeping_or_waking(&self, name: &str) -> bool {
        self.enabled() && self.lock().nodes.get(name).is_some_and(|st| st.phase.is_sleeping_or_waking())
    }
    pub fn barred_backends(&self) -> Vec<String> {
        if !self.enabled() { return Vec::new(); }
        self.lock().nodes.iter().filter(|(_, st)| st.phase.is_barred()).map(|(n, _)| n.clone()).collect()
    }

    pub async fn reconcile_on_startup(&self) {
        if !self.enabled() { return; }
        let now = (self.clock)();
        for (name, target) in &self.targets {
            let Some(marker_ts) = read_sleep_marker(&self.layout_dir, name) else { continue };
            let within_settle = marker_ts.is_some_and(|ts| (now - ts) < self.sleep_settle_s);
            if !within_settle && self.transport.probe_health(&target.backend).await && self.transport.promote_wake(target).await.is_ok() {
                remove_sleep_marker(&self.layout_dir, name);
                emit_structured_log(&json!({"ts": (self.clock)(), "event": "idle_sleep_reconcile_awake", "backend": name}));
            } else {
                let ts = marker_ts.unwrap_or(now);
                if let Some(st) = self.lock().nodes.get_mut(name) {
                    st.enter(NodePhase::Sleeping, ts, None);
                    st.sleep_dispatched_at = within_settle.then_some(ts);
                    st.generation = st.generation.saturating_add(1);
                }
                self.host.set_backend_sleeping(name, true);
                emit_structured_log(&json!({"ts": (self.clock)(), "event": "idle_sleep_reconcile_sleeping", "backend": name, "within_settle": within_settle}));
            }
        }
    }

    pub async fn run_until(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        if !self.enabled() { return; }
        let poll = safe_duration_secs(self.cfg.poll_interval_s, 0.25, 60.0);
        while !*shutdown.borrow() {
            self.tick_once().await;
            tokio::select! { biased; _ = shutdown.wait_for(|stop| *stop) => break, _ = tokio::time::sleep(poll) => {} }
        }
    }

    pub async fn tick_once(self: &Arc<Self>) {
        if !self.enabled() { return; }
        let now = (self.clock)();
        if self.host.cluster_busy() { self.lock().reset_idle_timers(); return; }
        let awake: Vec<String> = self.lock().nodes.iter()
            .filter(|(_, st)| st.phase == NodePhase::Awake).map(|(n, _)| n.clone()).collect();
        let blocked: Vec<(String, bool)> = awake.into_iter()
            .map(|n| { let b = self.blocker_for_node(&n, true).is_some(); (n, b) }).collect();
        let due: Vec<String> = {
            let mut state = self.lock();
            blocked.into_iter().filter_map(|(name, is_blocked)| {
                let st = state.nodes.get_mut(&name).filter(|s| s.phase == NodePhase::Awake)?;
                if is_blocked { st.idle_since = None; return None; }
                let since = *st.idle_since.get_or_insert(now);
                (now - since >= self.cfg.idle_timeout_s && st.retry_after.is_none_or(|u| now >= u)).then_some(name)
            }).collect()
        };
        let _ = self.sleep_many(due, true).await;
    }

    async fn sleep_many(self: &Arc<Self>, names: Vec<String>, auto: bool) -> Vec<String> {
        let handles: Vec<_> = names.into_iter().map(|n| {
            let ctl = Arc::clone(self);
            tokio::spawn(async move { ctl.sleep_one(&n, auto).await })
        }).collect();
        let mut errors = Vec::new();
        for h in handles {
            match h.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => errors.push(e),
                Err(e) => errors.push(format!("sleep task failed: {e}")),
            }
        }
        errors
    }

    fn blocker_for_node(&self, name: &str, check_cluster_idle: bool) -> Option<String> {
        let bx = &self.targets.get(name)?.backend.box_name;
        if check_cluster_idle && self.host.cluster_busy() { return Some("cluster has inflight requests".into()); }
        self.host.node_blocker(name, bx).map(|r| format!("{name} ({bx}): {r}"))
    }

    fn abort_drain(&self, name: &str, gen: u64, error: String) {
        let reverted = self.lock().nodes.get_mut(name).is_some_and(|st| {
            let ok = st.generation == gen && st.phase == NodePhase::Draining;
            if ok { st.clear_awake(Some(error)); }
            ok
        });
        if reverted { self.restore_awake(name); }
    }

    pub async fn sleep_one(self: &Arc<Self>, name: &str, auto: bool) -> Result<(), String> {
        let target = self.targets.get(name).cloned().ok_or_else(|| format!("unknown sleep target {name}"))?;
        if let Some(reason) = self.blocker_for_node(name, auto) { return Err(reason); }
        let (others, now) = (self.host.other_serving_backends(name), (self.clock)());
        let aborted = || format!("{name} sleep aborted by concurrent wake");
        let no_other = || format!("cannot sleep {name}: no other awake serving backend available");
        let gen = {
            let mut state = self.lock();
            match state.nodes[name].phase {
                NodePhase::Sleeping => return Ok(()),
                NodePhase::Draining | NodePhase::Dispatching => return Err(format!("{name} is already entering sleep")),
                NodePhase::Waking => return Err(format!("{name} is currently waking")),
                NodePhase::WakeFailed => return Err(format!("{name} is in wake_failed state")),
                NodePhase::Awake => {}
            }
            if !state.has_awake_other(&others) { return Err(no_other()); }
            let st = state.nodes.get_mut(name).unwrap();
            st.generation = st.generation.saturating_add(1);
            st.enter(NodePhase::Draining, now, None);
            st.idle_since = None;
            st.retry_after = None;
            st.generation
        };
        if let Err(err) = write_sleep_marker_ts(&self.layout_dir, name, now) {
            self.abort_drain(name, gen, "sleep marker write failed".into());
            return Err(format!("failed to write sleep marker for {name}: {err}"));
        }
        if !self.in_phase(name, gen, NodePhase::Draining) { remove_sleep_marker(&self.layout_dir, name); return Err(aborted()); }
        self.host.wake_switcher();

        let deadline = (self.clock)() + safe_duration_secs(self.cfg.drain_timeout_s, 0.5, 300.0).as_secs_f64();
        loop {
            if !self.in_phase(name, gen, NodePhase::Draining) { return Err(aborted()); }
            if let Some(reason) = self.blocker_for_node(name, auto) {
                self.abort_drain(name, gen, reason.clone());
                return Err(format!("{name} sleep aborted during drain: {reason}"));
            }
            if self.host.is_in_tp1_idle(name) { break; }
            if (self.clock)() >= deadline {
                let reason = format!("{name} did not reach tp1 idle within drain_timeout_s");
                self.abort_drain(name, gen, reason.clone());
                return Err(reason);
            }
            tokio::time::sleep(DRAIN_POLL_INTERVAL).await;
        }

        let (others_before_ssh, dispatch_ts) = (self.host.other_serving_backends(name), (self.clock)());
        let can_dispatch = {
            let mut state = self.lock();
            if !state.nodes.get(name).is_some_and(|st| st.generation == gen && st.phase == NodePhase::Draining) { return Err(aborted()); }
            let ok = state.has_awake_other(&others_before_ssh);
            if ok {
                let st = state.nodes.get_mut(name).unwrap();
                st.enter(NodePhase::Dispatching, dispatch_ts, None);
                st.ssh_in_flight = true;
                st.sleep_dispatched_at = Some(dispatch_ts);
            }
            ok
        };
        if !can_dispatch { let r = no_other(); self.abort_drain(name, gen, r.clone()); return Err(r); }
        self.write_marker_checked(name, dispatch_ts);
        let res = self.transport.send_sleep(&target).await;
        self.finish_sleep_dispatch(name, &target.backend.box_name, gen, auto, res)
    }

    fn finish_sleep_dispatch(
        &self, name: &str, bx: &str, gen: u64, auto: bool, res: Result<(), SleepSendError>,
    ) -> Result<(), String> {
        let ts = (self.clock)();
        let definite_fail = matches!(&res, Err(e) if !e.indeterminate);
        let committed = {
            let mut state = self.lock();
            let st = state.nodes.get_mut(name).unwrap();
            st.ssh_in_flight = false;
            st.sleep_dispatched_at = (!definite_fail).then_some(ts);
            let ok = st.generation == gen && st.phase == NodePhase::Dispatching;
            if ok {
                match &res {
                    Ok(()) => { st.enter(NodePhase::Sleeping, ts, None); state.sleeps_total += 1; }
                    Err(e) if e.indeterminate => st.enter(NodePhase::Sleeping, ts, Some(e.public.clone())),
                    Err(e) => { st.clear_awake(Some(e.public.clone())); st.retry_after = Some(ts + FAILED_SLEEP_BACKOFF_S); }
                }
            }
            ok
        };
        if !definite_fail { self.write_marker_checked(name, ts); }
        match res {
            Ok(()) if !committed => Err(format!("{name} sleep superseded by concurrent wake")),
            Ok(()) => {
                self.host.set_backend_sleeping(name, true);
                emit_structured_log(&json!({"ts": ts, "event": "idle_sleep_entered", "backend": name, "box": bx, "auto": auto}));
                Ok(())
            }
            Err(e) => {
                if committed {
                    if e.indeterminate { self.host.set_backend_sleeping(name, true); } else { self.restore_awake(name); }
                }
                let ev = if e.indeterminate { "idle_sleep_indeterminate" } else { "idle_sleep_failed" };
                emit_structured_log(&json!({"ts": ts, "event": ev, "backend": name, "box": bx, "error": e.detail}));
                Err(e.public)
            }
        }
    }

    pub fn wake_for_request(self: &Arc<Self>, target: Option<&str>) {
        if !self.enabled() { return; }
        if !self.cfg.wake_on_request { self.lock().reset_idle_timers(); return; }
        self.wake_nonblocking(target);
    }

    pub fn wake_nonblocking(self: &Arc<Self>, target: Option<&str>) {
        if !self.enabled() { return; }
        self.lock().reset_idle_timers();
        for name in self.resolve_targets(target) { let _ = self.trigger_wake_one(&name, false); }
    }

    /// Non-forced request-triggered wake for one target (used by sidecar auto-wake):
    /// honors `wake_on_request`, `is_operator_drained`, and `WakeFailed` backoff, and waits
    /// for completion if a wake was started/joined. Returns `true` when the node is `Awake`.
    pub async fn wake_target_for_request(self: &Arc<Self>, target: &str) -> bool {
        if !self.enabled() || !self.cfg.wake_on_request {
            return false;
        }
        let Some(notify) = self.trigger_wake_one(target, false) else {
            return self.lock().nodes.get(target).is_some_and(|st| st.phase == NodePhase::Awake);
        };
        let max_wait = safe_duration_secs(
            self.cfg.wake_timeout_s + SSH_WAKE_PROMOTE_TIMEOUT.as_secs_f64() + 5.0,
            2.0,
            620.0,
        );
        let notified = notify.notified();
        if self.lock().nodes.get(target).is_some_and(|st| st.phase == NodePhase::Waking) {
            let _ = tokio::time::timeout(max_wait, notified).await;
        }
        self.lock().nodes.get(target).is_some_and(|st| st.phase == NodePhase::Awake)
    }

    fn resolve_targets(&self, target: Option<&str>) -> Vec<String> {
        let Some(raw) = target.map(str::trim).filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all")) else {
            return self.targets.keys().cloned().collect();
        };
        if self.targets.contains_key(raw) { return vec![raw.to_string()]; }
        self.targets.iter().find(|(_, t)| t.backend.box_name == raw).map(|(k, _)| vec![k.clone()]).unwrap_or_default()
    }

    fn require_targets(&self, target: Option<&str>) -> Result<Vec<String>, (u16, String)> {
        if !self.enabled() { return Err((404, "cluster idle_sleep not enabled".into())); }
        let names = self.resolve_targets(target);
        if names.is_empty() { return Err((400, format!("unknown sleep target {:?}", target.unwrap_or("all")))); }
        Ok(names)
    }

    fn trigger_wake_one(self: &Arc<Self>, name: &str, force_wol: bool) -> Option<Arc<Notify>> {
        let target = self.targets.get(name)?.clone();
        if !force_wol && self.host.is_operator_drained(name) { return None; }
        let now = (self.clock)();
        let mut state = self.lock();
        state.reset_idle_timers();
        let st = state.nodes.get_mut(name)?;
        match st.phase {
            NodePhase::Awake if !force_wol => None,
            NodePhase::WakeFailed if !force_wol && st.retry_after.is_some_and(|until| now < until) => None,
            NodePhase::Draining => {
                st.generation = st.generation.saturating_add(1);
                st.clear_awake(None);
                st.wake_done.notify_waiters();
                drop(state);
                self.restore_awake(name);
                None
            }
            NodePhase::Waking => {
                if force_wol { st.wake_force_wol = true; }
                Some(Arc::clone(&st.wake_done))
            }
            _ => {
                if st.phase == NodePhase::Awake { st.sleep_dispatched_at = None; }
                st.generation = st.generation.saturating_add(1);
                st.wake_force_wol = force_wol;
                st.enter(NodePhase::Waking, now, None);
                st.wake_done = Arc::new(Notify::new());
                let (gen, n) = (st.generation, Arc::clone(&st.wake_done));
                drop(state);
                let (ctl, bname, notify) = (Arc::clone(self), name.to_string(), Arc::clone(&n));
                tokio::spawn(async move { ctl.drive_wake(bname, target, gen, notify).await });
                Some(n)
            }
        }
    }

    async fn drive_wake(&self, name: String, target: SleepNodeTarget, gen: u64, notify: Arc<Notify>) {
        let budget = safe_duration_secs(self.cfg.wake_timeout_s, 1.0, 600.0);
        let deadline = (self.clock)() + budget.as_secs_f64();
        let (mut saw_down, mut health_ok, mut attempt) = (false, false, 0u32);
        let (mut last_send_detail, mut last_promote_detail, bx) = (None, None, &target.backend.box_name);
        emit_structured_log(&json!({"ts": (self.clock)(), "event": "idle_sleep_wake_started", "backend": name, "box": bx}));

        loop {
            let is_forced = {
                let state = self.lock();
                match state.nodes.get(&name) {
                    Some(st) if st.generation == gen && st.phase == NodePhase::Waking => st.wake_force_wol,
                    _ => break,
                }
            };
            if !is_forced && self.host.is_operator_drained(&name) {
                let ts = (self.clock)();
                let paused = {
                    let mut state = self.lock();
                    state.nodes.get_mut(&name).is_some_and(|st| {
                        let ok = st.generation == gen && st.phase == NodePhase::Waking && !st.wake_force_wol;
                        if ok {
                            st.enter(NodePhase::Sleeping, ts, Some("wake paused: backend borrowed or drained".into()));
                        }
                        ok
                    })
                };
                if paused {
                    self.host.set_backend_sleeping(&name, true);
                    self.write_marker_checked(&name, ts);
                    break;
                }
            }
            if !health_ok {
                let nudge_tcp = attempt % TCP_NUDGE_EVERY_ATTEMPTS == 0;
                if let Err(err) = self.transport.send_wake(&target, self.broadcast_addr, nudge_tcp).await {
                    last_send_detail = Some(err);
                }
                attempt = attempt.saturating_add(1);
            }
            health_ok = self.transport.probe_health(&target.backend).await;
            if health_ok {
                let ready = {
                    let state = self.lock();
                    let Some(st) = state.nodes.get(&name) else { break };
                    if st.generation != gen || st.phase != NodePhase::Waking { break; }
                    !st.ssh_in_flight && (saw_down || st.sleep_dispatched_at.is_none_or(|t| (self.clock)() - t >= self.sleep_settle_s))
                };
                if ready {
                    match self.transport.promote_wake(&target).await {
                        Ok(()) => {
                            let now = (self.clock)();
                            let mut state = self.lock();
                            let Some(st) = state.nodes.get_mut(&name) else { break };
                            if st.generation != gen || st.phase != NodePhase::Waking || st.ssh_in_flight { break; }
                            st.clear_awake(None);
                            state.wakes_total += 1;
                            drop(state);
                            self.host.set_backend_sleeping(&name, false);
                            self.restore_awake(&name);
                            emit_structured_log(&json!({"ts": now, "event": "idle_sleep_woke", "backend": name, "box": bx}));
                            break;
                        }
                        Err(err) => { last_promote_detail = Some(err); }
                    }
                }
            } else { saw_down = true; }

            if (self.clock)() >= deadline {
                let public_err = if last_promote_detail.is_some() {
                    format!("{name} did not promote from DarkWake within {:.0}s", budget.as_secs_f64())
                } else {
                    let suffix = if last_send_detail.is_some() { "(WoL send error)" } else { "after WoL" };
                    format!("{name} did not become healthy within {:.0}s {suffix}", budget.as_secs_f64())
                };
                let ts = (self.clock)();
                let mut state = self.lock();
                if state.nodes.get_mut(&name).is_some_and(|st| {
                    let m = st.generation == gen;
                    if m {
                        st.wake_fail_streak = st.wake_fail_streak.saturating_add(1);
                        let exp = st.wake_fail_streak.saturating_sub(1).min(4) as i32;
                        let backoff_s = (WAKE_FAILED_BACKOFF_BASE_S * 2f64.powi(exp)).min(WAKE_FAILED_BACKOFF_MAX_S);
                        st.retry_after = Some(ts + backoff_s);
                        st.enter(NodePhase::WakeFailed, ts, Some(public_err.clone()));
                    }
                    m
                }) {
                    state.wake_failures += 1;
                    drop(state);
                    self.host.set_backend_sleeping(&name, true);
                    self.write_marker_checked(&name, ts);
                    let detail = last_promote_detail.or(last_send_detail);
                    emit_structured_log(&json!({"ts": ts, "event": "idle_sleep_wake_failed", "backend": name, "box": bx, "error": public_err, "detail": detail}));
                }
                break;
            }
            tokio::time::sleep(self.wake_retry_interval).await;
        }
        notify.notify_waiters();
    }

    pub async fn wake_targets(self: &Arc<Self>, target: Option<&str>, wait: bool) -> Result<Value, (u16, String)> {
        let names = self.require_targets(target)?;
        self.lock().reset_idle_timers();
        let (mut waiters, mut awake_probes) = (Vec::new(), Vec::new());
        for name in &names {
            if self.lock().nodes.get(name).is_some_and(|st| st.phase == NodePhase::Awake) {
                let (ctl, bname) = (Arc::clone(self), name.clone());
                awake_probes.push(tokio::spawn(async move {
                    if let Some(t) = ctl.targets.get(&bname).cloned() {
                        let _ = ctl.transport.send_wake(&t, ctl.broadcast_addr, true).await;
                        if ctl.transport.probe_health(&t.backend).await && ctl.transport.promote_wake(&t).await.is_ok() { return None; }
                    }
                    ctl.trigger_wake_one(&bname, true).map(|n| (bname, n))
                }));
            } else if let Some(n) = self.trigger_wake_one(name, true) { waiters.push((name.clone(), n)); }
        }
        if wait {
            for h in awake_probes { if let Ok(Some(w)) = h.await { waiters.push(w); } }
            let max_wait = safe_duration_secs(self.cfg.wake_timeout_s + SSH_WAKE_PROMOTE_TIMEOUT.as_secs_f64() + 5.0, 2.0, 620.0);
            for (name, notify) in waiters {
                let notified = notify.notified();
                if self.lock().nodes.get(&name).is_some_and(|st| st.phase == NodePhase::Waking) {
                    let _ = tokio::time::timeout(max_wait, notified).await;
                }
            }
        }
        Ok(self.stats())
    }

    pub async fn control(self: &Arc<Self>, action: &str, target: Option<&str>, wait: bool) -> Result<Value, (u16, String)> {
        if !self.enabled() { return Err((404, "cluster idle_sleep not enabled".into())); }
        match action {
            "status" => Ok(self.stats()),
            "wake" => self.wake_targets(target, wait).await,
            "sleep" => {
                let names = self.require_targets(target)?;
                let total = names.len();
                let errors = self.sleep_many(names, false).await;
                if errors.len() == total { return Err((409, errors.join("; "))); }
                let mut out = self.stats();
                if !errors.is_empty() { out["warnings"] = json!(errors); }
                Ok(out)
            }
            other => Err((400, format!("unsupported action {other:?}; expected \"sleep\", \"wake\", or \"status\""))),
        }
    }

    pub fn stats(&self) -> Value {
        let (now, state) = ((self.clock)(), self.lock());
        let mut max_idle: Option<f64> = None;
        let nodes: serde_json::Map<String, Value> = self.targets.iter().filter_map(|(name, target)| {
            let st = state.nodes.get(name)?;
            let idle_for = st.idle_since.map(|s| (now - s).max(0.0));
            if let Some(d) = idle_for { max_idle = Some(max_idle.map_or(d, |c| c.max(d))); }
            Some((name.clone(), json!({"box": target.backend.box_name, "state": st.phase.as_str(), "since": st.since, "idle_for_s": idle_for, "last_error": st.last_error})))
        }).collect();
        json!({
            "enabled": self.enabled(), "idle_timeout_s": self.cfg.idle_timeout_s, "idle_for_s": max_idle,
            "wake_on_request": self.cfg.wake_on_request, "sleeps_total": state.sleeps_total,
            "wakes_total": state.wakes_total, "wake_failures": state.wake_failures, "nodes": nodes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tempfile::TempDir;

    struct FakeHost {
        all_backends: Vec<String>,
        drained: Mutex<Vec<String>>,
        latch_busy: Mutex<HashMap<String, bool>>,
        marked_sleeping: Mutex<Vec<String>>,
        marked_awake: Mutex<Vec<String>>,
        tp1_polls_left: Mutex<usize>,
        busy_on_wake_switcher: Mutex<Option<String>>,
        busy_on_tp1_dissolve: Mutex<Option<String>>,
    }

    impl SleepHost for FakeHost {
        fn cluster_busy(&self) -> bool { false }
        fn node_blocker(&self, backend: &str, bx: &str) -> Option<&'static str> {
            if lock_unpoisoned(&self.drained).iter().any(|d| d == backend) { return Some("borrowed or operator-drained"); }
            (*lock_unpoisoned(&self.latch_busy).get(bx).unwrap_or(&false)).then_some("active or unknown Latch state")
        }
        fn is_in_tp1_idle(&self, _: &str) -> bool {
            let mut left = lock_unpoisoned(&self.tp1_polls_left);
            if *left == 0 { return true; }
            *left -= 1;
            if *left == 0 {
                if let Some(bx) = lock_unpoisoned(&self.busy_on_tp1_dissolve).clone() {
                    lock_unpoisoned(&self.latch_busy).insert(bx, true);
                }
            }
            false
        }
        fn other_serving_backends(&self, excluding: &str) -> Vec<String> {
            let drained = lock_unpoisoned(&self.drained);
            self.all_backends.iter().filter(|b| b.as_str() != excluding && !drained.iter().any(|d| d == *b)).cloned().collect()
        }
        fn wake_switcher(&self) {
            if let Some(bx) = lock_unpoisoned(&self.busy_on_wake_switcher).take() {
                lock_unpoisoned(&self.latch_busy).insert(bx, true);
            }
        }
        fn set_backend_sleeping(&self, name: &str, sleeping: bool) {
            lock_unpoisoned(if sleeping { &self.marked_sleeping } else { &self.marked_awake }).push(name.to_string());
        }
        fn is_operator_drained(&self, name: &str) -> bool {
            lock_unpoisoned(&self.drained).iter().any(|d| d == name)
        }
    }

    struct FakeTransport {
        sleep_calls: Mutex<Vec<String>>,
        wake_calls: Mutex<Vec<String>>,
        tcp_nudges: Mutex<Vec<String>>,
        promote_calls: Mutex<Vec<String>>,
        healthy: Mutex<HashMap<String, bool>>,
        sleep_err: Mutex<Option<SleepSendError>>,
        promote_err: Mutex<Option<String>>,
        wake_heals: AtomicBool,
        sleep_delay: Mutex<Option<Duration>>,
        keep_healthy_after_sleep: AtomicBool,
    }

    #[async_trait]
    impl SleepTransport for FakeTransport {
        async fn send_sleep(&self, node: &SleepNodeTarget) -> Result<(), SleepSendError> {
            let delay = *lock_unpoisoned(&self.sleep_delay);
            if let Some(d) = delay { tokio::time::sleep(d).await; }
            lock_unpoisoned(&self.sleep_calls).push(node.backend.name.clone());
            if let Some(err) = lock_unpoisoned(&self.sleep_err).clone() { return Err(err); }
            if !self.keep_healthy_after_sleep.load(Ordering::SeqCst) {
                lock_unpoisoned(&self.healthy).insert(node.backend.name.clone(), false);
            }
            Ok(())
        }
        async fn send_wake(&self, node: &SleepNodeTarget, _: Option<Ipv4Addr>, nudge_tcp: bool) -> Result<(), String> {
            lock_unpoisoned(&self.wake_calls).push(node.backend.name.clone());
            if nudge_tcp { lock_unpoisoned(&self.tcp_nudges).push(node.backend.name.clone()); }
            if self.wake_heals.load(Ordering::SeqCst) {
                lock_unpoisoned(&self.healthy).entry(node.backend.name.clone()).and_modify(|h| *h = true).or_insert(true);
            }
            Ok(())
        }
        async fn promote_wake(&self, node: &SleepNodeTarget) -> Result<(), String> {
            lock_unpoisoned(&self.promote_calls).push(node.backend.name.clone());
            if let Some(err) = lock_unpoisoned(&self.promote_err).clone() { return Err(err); }
            Ok(())
        }
        async fn probe_health(&self, backend: &BackendSpec) -> bool {
            lock_unpoisoned(&self.healthy).get(&backend.name).copied().unwrap_or(false)
        }
    }

    struct Harness {
        dir: TempDir,
        now: Arc<Mutex<f64>>,
        host: Arc<FakeHost>,
        transport: Arc<FakeTransport>,
        ctl: Arc<IdleSleepController>,
    }

    fn backend(name: &str, url: &str, bx: &str) -> BackendSpec {
        BackendSpec::from_config(&crate::types::BackendConfig {
            name: name.into(), url: url.into(), box_name: bx.into(),
            mem_total_gb: Some(256.0), chip: None, cpu_cores: None, gpu_cores: None,
        }).unwrap()
    }

    impl Harness {
        fn new(targets: &[&str], fake_clock: bool, settle_s: f64, wake_timeout_s: f64) -> Self {
            let (dir, now) = (TempDir::new().unwrap(), Arc::new(Mutex::new(1000.0f64)));
            let clock: SleepClock = if fake_clock {
                let n = Arc::clone(&now);
                Arc::new(move || *lock_unpoisoned(&n))
            } else { Arc::new(unix_now_s) };
            let mut specs = vec![backend("S1", "http://127.0.0.1:11311", "studio1")];
            let (mut nodes, mut healthy, mut all) = (BTreeMap::new(), HashMap::new(), vec!["S1".into()]);
            for (i, &t) in targets.iter().enumerate() {
                let n = i + 2;
                specs.push(backend(t, &format!("http://10.254.1{n}.{n}:1131{n}"), &format!("studio{n}")));
                nodes.insert(t.into(), IdleSleepNodeConfig {
                    lan_ip: format!("192.168.86.10{n}"), mac: format!("7c:d6:2c:06:47:0{n}"),
                    alt_macs: vec![], ssh_host: None, wake_port: 22,
                });
                healthy.insert(t.into(), true);
                all.push(t.into());
            }
            let cfg = IdleSleepConfig {
                enabled: true, idle_timeout_s: 10.0, drain_timeout_s: 2.0, wake_timeout_s,
                poll_interval_s: 1.0, broadcast_addr: Some("192.168.86.255".into()),
                wake_on_request: true, allow_without_latch_guard: false, nodes,
            };
            let host = Arc::new(FakeHost {
                all_backends: all, drained: Mutex::new(vec![]), latch_busy: Mutex::new(HashMap::new()),
                marked_sleeping: Mutex::new(vec![]), marked_awake: Mutex::new(vec![]),
                tp1_polls_left: Mutex::new(0), busy_on_wake_switcher: Mutex::new(None), busy_on_tp1_dissolve: Mutex::new(None),
            });
            let transport = Arc::new(FakeTransport {
                sleep_calls: Mutex::new(vec![]), wake_calls: Mutex::new(vec![]), tcp_nudges: Mutex::new(vec![]),
                promote_calls: Mutex::new(vec![]),
                healthy: Mutex::new(healthy), sleep_err: Mutex::new(None), promote_err: Mutex::new(None),
                wake_heals: AtomicBool::new(true), sleep_delay: Mutex::new(None), keep_healthy_after_sleep: AtomicBool::new(false),
            });
            let mut ctl = Arc::try_unwrap(IdleSleepController::new(
                cfg, dir.path().to_path_buf(), &specs,
                Arc::clone(&host) as Arc<dyn SleepHost>, Arc::clone(&transport) as Arc<dyn SleepTransport>,
            ).unwrap()).ok().unwrap();
            ctl.clock = clock;
            ctl.sleep_settle_s = settle_s;
            ctl.wake_retry_interval = Duration::from_millis(15);
            Self { dir, now, host, transport, ctl: Arc::new(ctl) }
        }
        fn set_now(&self, t: f64) { *lock_unpoisoned(&self.now) = t; }
        fn has_marker(&self, name: &str) -> bool { read_sleep_marker(self.dir.path(), name).is_some() }
    }

    #[test]
    fn parse_mac_and_magic_packet() {
        let mac = parse_mac("7c:d6:2c:06:47:e5").unwrap();
        assert_eq!((mac, parse_mac("7C-D6-2C-06-47-E5").unwrap()), ([0x7c, 0xd6, 0x2c, 0x06, 0x47, 0xe5], mac));
        for bad in ["00:00:00:00:00:00", "ff:ff:ff:ff:ff:ff", "7c:d6:2c:06:47", "zz:d6:2c:06:47:e5"] {
            assert!(parse_mac(bad).is_err());
        }
        let pkt = build_magic_packet(mac);
        assert!(pkt[..6] == [0xff; 6] && pkt[6..].as_chunks::<6>().0 == [mac; 16]);
    }

    #[tokio::test]
    async fn auto_sleep_and_wake_lifecycle() {
        let h = Harness::new(&["S2"], true, 6.0, 5.0);
        h.ctl.tick_once().await;
        assert!(!h.ctl.is_barred("S2"));
        h.set_now(1011.0);
        h.ctl.tick_once().await;
        assert!(h.ctl.is_barred("S2") && h.has_marker("S2"));
        assert_eq!((lock_unpoisoned(&h.transport.sleep_calls).as_slice(), lock_unpoisoned(&h.host.marked_sleeping).as_slice()), (&["S2".into()][..], &["S2".into()][..]));
        assert_eq!(h.ctl.stats()["nodes"]["S2"]["state"], json!("sleeping"));

        h.set_now(1020.0);
        let res = h.ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert!(!h.ctl.is_barred("S2") && !h.has_marker("S2"));
        assert_eq!((&res["nodes"]["S2"]["state"], &res["wakes_total"]), (&json!("awake"), &json!(1)));
        assert_eq!((lock_unpoisoned(&h.transport.promote_calls).as_slice(), lock_unpoisoned(&h.host.marked_awake).as_slice()), (&["S2".into()][..], &["S2".into()][..]));
    }

    #[tokio::test]
    async fn latch_busy_blocks_and_restarts_full_idle_timeout_when_free() {
        let h = Harness::new(&["S2"], true, 6.0, 5.0);
        lock_unpoisoned(&h.host.latch_busy).insert("studio2".into(), true);
        h.ctl.tick_once().await;
        h.set_now(1050.0);
        h.ctl.tick_once().await;
        assert!(!h.ctl.is_barred("S2"));
        let err = h.ctl.control("sleep", Some("S2"), false).await.unwrap_err();
        assert!(err.0 == 409 && err.1.contains("Latch"));

        lock_unpoisoned(&h.host.latch_busy).insert("studio2".into(), false);
        for t in [1055.0, 1064.0] {
            h.set_now(t);
            h.ctl.tick_once().await;
            assert!(!h.ctl.is_barred("S2"), "must wait full 10s after Latch clears (t={t})");
        }
        h.set_now(1066.0);
        h.ctl.tick_once().await;
        assert!(h.ctl.is_barred("S2"));
    }

    #[tokio::test]
    async fn sleeping_node_stale_latch_does_not_block_other_awake_nodes() {
        let h = Harness::new(&["S2", "S3"], true, 6.0, 5.0);
        h.ctl.sleep_one("S2", false).await.unwrap();
        lock_unpoisoned(&h.host.latch_busy).insert("studio2".into(), true);
        h.ctl.tick_once().await;
        h.set_now(1020.0);
        h.ctl.tick_once().await;
        assert!(h.ctl.is_barred("S3"));
    }

    #[tokio::test]
    async fn runtime_guard_refuses_to_sleep_last_serving_backend() {
        let h = Harness::new(&["S2", "S3"], true, 6.0, 5.0);
        lock_unpoisoned(&h.host.drained).push("S1".into());
        h.ctl.sleep_one("S2", false).await.unwrap();
        let err = h.ctl.sleep_one("S3", false).await.unwrap_err();
        assert!(err.contains("no other awake serving backend") && !h.ctl.is_barred("S3"));
    }

    #[tokio::test]
    async fn reconcile_on_startup_honors_settle_window_and_clears_old_awake_marker() {
        let h = Harness::new(&["S2"], true, 20.0, 5.0);
        h.set_now(1005.0);
        write_sleep_marker_ts(h.dir.path(), "S2", 1000.0).unwrap();
        h.ctl.reconcile_on_startup().await;
        assert!(h.ctl.is_barred("S2") && h.has_marker("S2"));

        let h2 = Harness::new(&["S2"], true, 20.0, 5.0);
        h2.set_now(1030.0);
        write_sleep_marker_ts(h2.dir.path(), "S2", 1000.0).unwrap();
        h2.ctl.reconcile_on_startup().await;
        assert!(!h2.ctl.is_barred("S2") && !h2.has_marker("S2"));
    }

    #[tokio::test]
    async fn ssh_failure_rolls_back_sets_backoff_and_sanitizes_public_error() {
        let h = Harness::new(&["S2"], true, 6.0, 5.0);
        *lock_unpoisoned(&h.transport.sleep_err) = Some(SleepSendError {
            public: "ssh sleep failed (exit 1)".into(), detail: "sudo: password required (secret-path)".into(), indeterminate: false,
        });
        assert_eq!(h.ctl.sleep_one("S2", false).await.unwrap_err(), "ssh sleep failed (exit 1)");
        assert!(!h.ctl.is_barred("S2") && !h.has_marker("S2"));
        assert!(!h.ctl.stats()["nodes"]["S2"]["last_error"].as_str().unwrap().contains("secret-path"));
        h.ctl.tick_once().await;
        h.set_now(1020.0);
        h.ctl.tick_once().await;
        assert_eq!(lock_unpoisoned(&h.transport.sleep_calls).len(), 1);
    }

    #[tokio::test]
    async fn indeterminate_ssh_error_fails_closed_to_sleeping() {
        let h = Harness::new(&["S2"], true, 6.0, 5.0);
        *lock_unpoisoned(&h.transport.sleep_err) = Some(SleepSendError {
            public: "ssh sleep failed (exit 255)".into(), detail: "connection closed".into(), indeterminate: true,
        });
        assert!(h.ctl.sleep_one("S2", false).await.unwrap_err().contains("exit 255"));
        assert!(h.ctl.is_barred("S2") && h.has_marker("S2") && h.ctl.stats()["nodes"]["S2"]["state"] == json!("sleeping"));
    }

    #[tokio::test]
    async fn wake_timeout_transitions_to_wake_failed_and_keeps_barred() {
        let h = Harness::new(&["S2"], false, 0.1, 1.0);
        h.transport.wake_heals.store(false, Ordering::SeqCst);
        h.ctl.sleep_one("S2", false).await.unwrap();
        let stats = h.ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert!(h.ctl.is_barred("S2"));
        assert_eq!((&stats["nodes"]["S2"]["state"], &stats["wake_failures"]), (&json!("wake_failed"), &json!(1)));
    }

    #[tokio::test]
    async fn wake_during_slow_ssh_restarts_settle_clock_on_ssh_return() {
        let h = Harness::new(&["S2"], false, 0.15, 5.0);
        *lock_unpoisoned(&h.transport.sleep_delay) = Some(Duration::from_millis(120));
        h.transport.keep_healthy_after_sleep.store(true, Ordering::SeqCst);
        let ctl_c = Arc::clone(&h.ctl);
        let task = tokio::spawn(async move { ctl_c.sleep_one("S2", false).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        h.ctl.wake_for_request(Some("S2"));
        let _ = task.await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(h.ctl.is_barred("S2") && h.ctl.stats()["nodes"]["S2"]["state"] == json!("waking"));
        lock_unpoisoned(&h.transport.healthy).insert("S2".into(), false);
        assert_eq!(h.ctl.wake_targets(Some("S2"), true).await.unwrap()["nodes"]["S2"]["state"], json!("awake"));
    }

    #[tokio::test]
    async fn explicit_wake_from_awake_still_sends_wol_and_probes() {
        let h = Harness::new(&["S2"], false, 0.1, 5.0);
        lock_unpoisoned(&h.transport.healthy).insert("S2".into(), false);
        assert_eq!(h.ctl.wake_targets(Some("S2"), true).await.unwrap()["nodes"]["S2"]["state"], json!("awake"));
        assert!(!lock_unpoisoned(&h.transport.wake_calls).is_empty());
    }

    #[tokio::test]
    async fn cancelled_control_sleep_mid_ssh_still_completes_and_wakes_with_wol() {
        let h = Harness::new(&["S2"], false, 0.1, 5.0);
        *lock_unpoisoned(&h.transport.sleep_delay) = Some(Duration::from_millis(120));
        let ctl_c = Arc::clone(&h.ctl);
        let req = tokio::spawn(async move { ctl_c.control("sleep", Some("S2"), false).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        req.abort();
        let _ = req.await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(h.ctl.is_barred("S2") && h.ctl.stats()["nodes"]["S2"]["state"] == json!("sleeping"));
        assert_eq!(h.ctl.wake_targets(Some("S2"), true).await.unwrap()["nodes"]["S2"]["state"], json!("awake"));
    }

    #[tokio::test]
    async fn concurrent_wake_during_failed_ssh_never_marks_awake_node_down() {
        let h = Harness::new(&["S2"], false, 0.05, 5.0);
        *lock_unpoisoned(&h.transport.sleep_delay) = Some(Duration::from_millis(80));
        *lock_unpoisoned(&h.transport.sleep_err) = Some(SleepSendError {
            public: "ssh sleep failed (exit 1)".into(), detail: "sudo failed".into(), indeterminate: false,
        });
        let ctl_c = Arc::clone(&h.ctl);
        let task = tokio::spawn(async move { ctl_c.sleep_one("S2", false).await });
        tokio::time::sleep(Duration::from_millis(25)).await;
        h.ctl.wake_for_request(Some("S2"));
        let _ = task.await;
        assert_eq!(h.ctl.wake_targets(Some("S2"), true).await.unwrap()["nodes"]["S2"]["state"], json!("awake"));
        assert!(lock_unpoisoned(&h.host.marked_sleeping).is_empty());
    }

    #[tokio::test]
    async fn post_bar_blocker_aborts_sleep_whether_already_tp1_idle_or_dissolving() {
        // Case 1: already tp1-idle, Latch goes busy after bar (on wake_switcher).
        let h1 = Harness::new(&["S2"], false, 0.1, 5.0);
        *lock_unpoisoned(&h1.host.busy_on_wake_switcher) = Some("studio2".into());
        let err = h1.ctl.sleep_one("S2", false).await.unwrap_err();
        assert!(err.contains("Latch") && !h1.ctl.is_barred("S2") && !h1.has_marker("S2"));
        assert!(lock_unpoisoned(&h1.transport.sleep_calls).is_empty());

        // Case 2: TP group dissolving, Latch goes busy during drain before final tp1-idle check.
        let h2 = Harness::new(&["S2"], false, 0.1, 5.0);
        *lock_unpoisoned(&h2.host.tp1_polls_left) = 1;
        *lock_unpoisoned(&h2.host.busy_on_tp1_dissolve) = Some("studio2".into());
        let err = h2.ctl.sleep_one("S2", false).await.unwrap_err();
        assert!(err.contains("Latch") && !h2.ctl.is_barred("S2") && !h2.has_marker("S2"));
        assert!(lock_unpoisoned(&h2.transport.sleep_calls).is_empty());
    }

    #[tokio::test]
    async fn darkwake_promote_failure_fails_closed_in_wake_and_reconcile() {
        let h = Harness::new(&["S2"], false, 0.05, 0.25);
        *lock_unpoisoned(&h.transport.promote_err) = Some("ssh promote failed (secret-stderr)".into());
        h.ctl.sleep_one("S2", false).await.unwrap();
        let stats = h.ctl.wake_targets(Some("S2"), true).await.unwrap();
        let last_err = stats["nodes"]["S2"]["last_error"].as_str().unwrap();
        assert!(h.ctl.is_barred("S2") && h.has_marker("S2"));
        assert_eq!((&stats["nodes"]["S2"]["state"], &stats["wake_failures"]), (&json!("wake_failed"), &json!(1)));
        assert!(last_err.contains("DarkWake") && !last_err.contains("secret-stderr"));
        assert!(lock_unpoisoned(&h.host.marked_awake).is_empty());

        let h2 = Harness::new(&["S2"], true, 20.0, 5.0);
        h2.set_now(1030.0);
        *lock_unpoisoned(&h2.transport.promote_err) = Some("ssh promote failed".into());
        write_sleep_marker_ts(h2.dir.path(), "S2", 1000.0).unwrap();
        h2.ctl.reconcile_on_startup().await;
        assert!(h2.ctl.is_barred("S2") && h2.has_marker("S2"));

        // Explicit wake from Awake with failing promote also fails closed and persists the sleep marker.
        let h3 = Harness::new(&["S2"], false, 0.05, 0.25);
        *lock_unpoisoned(&h3.transport.promote_err) = Some("ssh promote failed".into());
        let s3 = h3.ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert!(h3.ctl.is_barred("S2") && h3.has_marker("S2") && s3["nodes"]["S2"]["state"] == json!("wake_failed"));
    }

    #[tokio::test]
    async fn wake_for_request_skips_operator_drained_and_backs_off_after_wake_failed() {
        let h = Harness::new(&["S2"], false, 0.05, 0.12);
        h.transport.wake_heals.store(false, Ordering::SeqCst);
        h.ctl.sleep_one("S2", false).await.unwrap();

        // Operator borrow/drain blocks automatic request-triggered wakes.
        lock_unpoisoned(&h.host.drained).push("S2".into());
        h.ctl.wake_for_request(Some("S2"));
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(lock_unpoisoned(&h.transport.wake_calls).is_empty());
        assert_eq!(h.ctl.stats()["nodes"]["S2"]["state"], json!("sleeping"));

        // Clear borrow -> explicit wake fails and arms retry_after backoff.
        lock_unpoisoned(&h.host.drained).clear();
        let s = h.ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(s["nodes"]["S2"]["state"], json!("wake_failed"));
        let wakes_after_fail = lock_unpoisoned(&h.transport.wake_calls).len();
        let nudges_after_fail = lock_unpoisoned(&h.transport.tcp_nudges).len();
        assert!(wakes_after_fail >= 2, "expected multiple WoL retries before timeout");
        assert!(nudges_after_fail <= (wakes_after_fail / TCP_NUDGE_EVERY_ATTEMPTS as usize) + 1);

        // Automatic request wake must respect WakeFailed backoff instead of re-entering Waking immediately.
        h.ctl.wake_for_request(Some("S2"));
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(lock_unpoisoned(&h.transport.wake_calls).len(), wakes_after_fail);
        assert_eq!(h.ctl.stats()["nodes"]["S2"]["state"], json!("wake_failed"));

        // Explicit wake bypasses backoff and succeeds once healthy.
        h.transport.wake_heals.store(true, Ordering::SeqCst);
        let s2 = h.ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(s2["nodes"]["S2"]["state"], json!("awake"));
    }

    #[tokio::test]
    async fn drive_wake_stops_wol_once_health_is_up_during_promote_retries() {
        let h = Harness::new(&["S2"], false, 0.02, 0.15);
        *lock_unpoisoned(&h.transport.promote_err) = Some("ssh reset".into());
        h.ctl.sleep_one("S2", false).await.unwrap();
        let s = h.ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(s["nodes"]["S2"]["state"], json!("wake_failed"));
        // Once wake_heals flips health to true on attempt 0, subsequent promote retries must not spam send_wake.
        assert_eq!(lock_unpoisoned(&h.transport.wake_calls).len(), 1);
        assert!(lock_unpoisoned(&h.transport.promote_calls).len() >= 2);
    }

    #[tokio::test]
    async fn mid_wake_operator_drain_pauses_auto_wake_and_explicit_wake_upgrades_force_wol() {
        // Case 1: operator drain arrives mid-auto-wake -> pauses cleanly back to Sleeping without incrementing wake_failures.
        let h1 = Harness::new(&["S2"], false, 0.02, 0.5);
        h1.transport.wake_heals.store(false, Ordering::SeqCst);
        h1.ctl.sleep_one("S2", false).await.unwrap();
        h1.ctl.wake_for_request(Some("S2"));
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(h1.ctl.stats()["nodes"]["S2"]["state"], json!("waking"));
        lock_unpoisoned(&h1.host.drained).push("S2".into());
        tokio::time::sleep(Duration::from_millis(45)).await;
        assert_eq!(h1.ctl.stats()["nodes"]["S2"]["state"], json!("sleeping"));
        assert_eq!(h1.ctl.stats()["wake_failures"], json!(0));

        // Case 2: explicit wake_targets joins an in-flight auto-wake -> upgrades force_wol so operator drain cannot abort it.
        let h2 = Harness::new(&["S2"], false, 0.02, 0.5);
        h2.transport.wake_heals.store(false, Ordering::SeqCst);
        h2.ctl.sleep_one("S2", false).await.unwrap();
        h2.ctl.wake_for_request(Some("S2"));
        tokio::time::sleep(Duration::from_millis(20)).await;
        let ctl_c = Arc::clone(&h2.ctl);
        let explicit = tokio::spawn(async move { ctl_c.wake_targets(Some("S2"), true).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        lock_unpoisoned(&h2.host.drained).push("S2".into());
        h2.transport.wake_heals.store(true, Ordering::SeqCst);
        let res = explicit.await.unwrap().unwrap();
        assert_eq!(res["nodes"]["S2"]["state"], json!("awake"));
    }

    #[tokio::test]
    async fn wake_failed_from_awake_marks_backend_sleeping_and_port_22_nudge_is_suppressed() {
        assert!(!should_tcp_nudge(true, 22));
        assert!(!should_tcp_nudge(false, 11322));
        assert!(should_tcp_nudge(true, 11322));

        let h = Harness::new(&["S2"], false, 0.02, 0.12);
        *lock_unpoisoned(&h.transport.promote_err) = Some("ssh promote failed".into());
        let s = h.ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(s["nodes"]["S2"]["state"], json!("wake_failed"));
        assert_eq!(*lock_unpoisoned(&h.host.marked_sleeping), vec!["S2".to_string()]);
    }
}
