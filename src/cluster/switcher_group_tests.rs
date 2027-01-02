//! 3-state (`4xTP1 <-> 2xTP2 <-> TP4`) controller scenarios, one per retained failure case of
//! `tp2-pairs-plan.md` (F1..F17), driven against a fake 4-box cluster with a controlled clock.

use super::*;
use super::groups::{HeldMembers, HoldKey};
use crate::types::SwitchGroupConfig;
use async_trait::async_trait;
use std::sync::atomic::{AtomicBool, AtomicU64};
use tempfile::TempDir;
use tokio::sync::Semaphore;

const NAMES: [&str; 4] = ["S1", "S2", "S3", "S4"];
const HOLD_S: f64 = 30.0;

#[derive(Clone)]
struct FakeBox {
    mode: String,
    group: Option<String>,
    size: u32,
    n: u64,
    hw: u64,
    state: String,
    role: String,
    quarantined: bool,
    admitting: bool,
    room_mib: u64,
    skew_ms: i64,
    dead: bool,
    poll_status: Option<u16>,
    fail: HashSet<&'static str>,
    ignores_release: bool,
    poisoned_by_abort: bool,
    /// Answers to successive polls while formed (`false` is a 503); the last one repeats.
    formed_polls: Vec<bool>,
}

impl FakeBox {
    fn tp1() -> Self {
        Self {
            mode: "tp1".to_string(),
            group: None,
            size: 1,
            n: 0,
            hw: 0,
            state: "idle".to_string(),
            role: "none".to_string(),
            quarantined: false,
            admitting: true,
            room_mib: 32768,
            skew_ms: 0,
            dead: false,
            poll_status: None,
            fail: HashSet::new(),
            ignores_release: false,
            poisoned_by_abort: false,
            formed_polls: Vec::new(),
        }
    }

    fn next_formed_poll_ok(&mut self) -> bool {
        match self.formed_polls.len() {
            0 => true,
            1 => self.formed_polls[0],
            _ => self.formed_polls.remove(0),
        }
    }

    fn formed(group: &str, size: u32, n: u64, role: &str) -> Self {
        Self {
            mode: format!("tp{size}"),
            group: Some(group.to_string()),
            size,
            n,
            hw: n,
            state: "formed".to_string(),
            role: role.to_string(),
            admitting: role == "leader",
            ..Self::tp1()
        }
    }

    fn back_to_tp1(&mut self, state: &str) {
        self.mode = "tp1".to_string();
        self.group = None;
        self.size = 1;
        self.state = state.to_string();
        self.role = "none".to_string();
        self.admitting = true;
    }

    fn report(&self) -> Value {
        json!({
            "mode": self.mode,
            "group": self.group,
            "size": self.size,
            "n": self.n,
            "high_water": self.hw,
            "state": self.state,
            "role": self.role,
            "peers": self.size - 1,
            "progress": null,
            "quarantined": self.quarantined,
            "admitting": self.admitting,
            "in_flight": 0,
            "stalled_ms": 0,
            "failure": "none",
            "failure_rank": null,
            "clock_ms": (unix_now_s() * 1000.0) as i64 + self.skew_ms,
            "room_mib": self.room_mib,
            "build_id": "test-build",
            "cache_rdma": true,
        })
    }
}

#[derive(Clone, Debug)]
struct Call {
    backend: String,
    cmd: String,
    n: u64,
    payload: Value,
    switch_n_on_disk: Option<u64>,
}

struct Gate {
    backend: String,
    cmd: String,
    reached: Arc<Semaphore>,
    open: Arc<Semaphore>,
}

struct GateHandle {
    reached: Arc<Semaphore>,
    open: Arc<Semaphore>,
}

impl GateHandle {
    async fn reached(&self) {
        within(self.reached.acquire()).await.unwrap().forget();
    }

    fn open(&self) {
        self.open.add_permits(1);
    }
}

async fn within<F: std::future::Future>(fut: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), fut)
        .await
        .expect("timed out")
}

/// Four model servers speaking the `/v1/internal/*` contract, with injectable faults.
struct FakeCluster {
    layout_dir: PathBuf,
    boxes: Mutex<HashMap<String, FakeBox>>,
    calls: Mutex<Vec<Call>>,
    gate: Mutex<Option<Gate>>,
}

impl FakeCluster {
    /// Park the next `cmd` sent to `backend` until the returned handle opens it.
    fn gate(&self, backend: &str, cmd: &str) -> GateHandle {
        let handle = GateHandle {
            reached: Arc::new(Semaphore::new(0)),
            open: Arc::new(Semaphore::new(0)),
        };
        *self.gate.lock().unwrap() = Some(Gate {
            backend: backend.to_string(),
            cmd: cmd.to_string(),
            reached: handle.reached.clone(),
            open: handle.open.clone(),
        });
        handle
    }

    fn take_gate(&self, backend: &str, cmd: &str) -> Option<Gate> {
        let mut gate = self.gate.lock().unwrap();
        if gate.as_ref().is_some_and(|g| g.backend == backend && g.cmd == cmd) {
            gate.take()
        } else {
            None
        }
    }

    fn release_group(boxes: &mut HashMap<String, FakeBox>, caller: &str) {
        let me = boxes[caller].clone();
        for (name, bx) in boxes.iter_mut() {
            let same_attempt = bx.group == me.group && bx.n == me.n && bx.state == "formed";
            let reached = name == caller || me.role == "leader";
            if same_attempt && reached && !bx.ignores_release {
                bx.back_to_tp1("released");
            }
        }
    }

    fn apply(boxes: &mut HashMap<String, FakeBox>, backend: &str, cmd: &str, payload: &Value) -> (u16, Value) {
        let n = payload.get("n").and_then(Value::as_u64).unwrap_or(0);
        let b = boxes.get_mut(backend).unwrap();
        // The model server checks any wall deadline it is sent against its own clock first.
        if let Some(deadline_ms) = payload.get("deadline_ms").and_then(Value::as_i64) {
            let ahead = deadline_ms - ((unix_now_s() * 1000.0) as i64 + b.skew_ms);
            if ahead <= 0 || ahead > 10_000 {
                return (400, json!({"reason": "deadline"}));
            }
        }
        if b.fail.contains(cmd) {
            return (500, json!({"ok": false}));
        }
        if n < b.hw {
            return (409, json!({"reason": "stale", "high_water": b.hw}));
        }
        match cmd {
            "drain" => {
                b.n = n;
                b.hw = n;
                b.state = "draining".to_string();
                b.admitting = false;
                (200, json!({"drained": true}))
            }
            "form" | "join" => {
                if b.n != n || b.state != "draining" {
                    return (409, json!({"reason": "not_drained"}));
                }
                let size = payload["size"].as_u64().unwrap() as u32;
                b.mode = format!("tp{size}");
                b.group = payload["group"].as_str().map(str::to_string);
                b.size = size;
                b.state = "formed".to_string();
                b.role = if cmd == "form" { "leader" } else { "follower" }.to_string();
                b.admitting = cmd == "form";
                (200, b.report())
            }
            "tp1" => {
                if b.state != "formed" || b.n != n {
                    return (409, json!({"reason": "not_formed"}));
                }
                Self::release_group(boxes, backend);
                (200, json!({"ok": true}))
            }
            "abort" => {
                b.back_to_tp1("aborted");
                b.n = n;
                b.hw = n;
                b.quarantined = b.quarantined || b.poisoned_by_abort;
                (200, b.report())
            }
            _ => (404, json!({"error": "unknown"})),
        }
    }
}

#[async_trait]
impl InternalApi for FakeCluster {
    fn current_key(&self) -> Option<String> {
        Some("k".to_string())
    }

    async fn call(
        &self,
        backend: &BackendSpec,
        _method: &str,
        path: &str,
        payload: Option<&Value>,
        _timeout: Duration,
    ) -> (u16, Option<Value>, Option<String>) {
        let cmd = path.rsplit('/').next().unwrap_or("");
        let payload = payload.cloned().unwrap_or(Value::Null);
        if cmd != "mode" {
            let switch_n_on_disk = std::fs::read_to_string(self.layout_dir.join("switch.n"))
                .ok()
                .and_then(|s| s.trim().parse().ok());
            self.calls.lock().unwrap().push(Call {
                backend: backend.name.clone(),
                cmd: cmd.to_string(),
                n: payload.get("n").and_then(Value::as_u64).unwrap_or(0),
                payload: payload.clone(),
                switch_n_on_disk,
            });
        }
        if let Some(gate) = self.take_gate(&backend.name, cmd) {
            gate.reached.add_permits(1);
            gate.open.acquire().await.unwrap().forget();
        }

        let mut boxes = self.boxes.lock().unwrap();
        let b = boxes.get_mut(&backend.name).unwrap();
        if b.dead {
            return (0, None, Some("connect: refused".to_string()));
        }
        if cmd == "mode" {
            let unanswered = b.state == "formed" && !b.next_formed_poll_ok();
            return match b.poll_status.or(unanswered.then_some(503)) {
                Some(status) => (status, None, None),
                None => (200, Some(b.report()), None),
            };
        }
        let (status, body) = Self::apply(&mut boxes, &backend.name, cmd, &payload);
        (status, Some(body), None)
    }
}

type PreimportFromBehavior =
    Arc<dyn Fn(&str, &[String], f64) -> Value + Send + Sync>;
type PreimportOpenObs = (String, Vec<(String, bool, bool)>);

#[derive(Default)]
struct GroupHost {
    active: AtomicU64,
    sessions: AtomicU64,
    inflight: Mutex<HashMap<String, u64>>,
    parked: Mutex<HashSet<String>>,
    sleeping: Mutex<HashSet<String>>,
    down: Mutex<HashSet<String>>,
    credits_dropped: Mutex<Vec<String>>,
    long_prefills: AtomicU64,
    preimports: Mutex<Vec<String>>,
    preimport_open_during: Mutex<Vec<PreimportOpenObs>>,
    preimport_delay_ms: AtomicU64,
    preimport_from_hook: Mutex<Option<PreimportFromBehavior>>,
    mover: Mutex<Option<Arc<crate::cluster::mover::Mover>>>,
    ctl_weak: Mutex<Option<std::sync::Weak<SwitchController>>>,
    events: Mutex<Vec<Value>>,
}

#[async_trait]
impl SwitchHost for GroupHost {
    fn total_inflight(&self) -> u64 {
        self.inflight.lock().unwrap().values().sum()
    }
    fn active_sessions(&self) -> u64 {
        self.sessions.load(Ordering::Relaxed)
    }
    fn active_generations(&self) -> u64 {
        self.active.load(Ordering::Relaxed)
    }
    fn long_prefills(&self) -> u64 {
        self.long_prefills.load(Ordering::Relaxed)
    }
    fn inflight_of(&self, backend_names: &[String]) -> u64 {
        let inflight = self.inflight.lock().unwrap();
        backend_names.iter().filter_map(|n| inflight.get(n)).sum()
    }
    fn is_borrowed_or_drained(&self, backend_name: &str) -> bool {
        self.parked.lock().unwrap().contains(backend_name)
            || self.sleeping.lock().unwrap().contains(backend_name)
    }
    fn is_sleeping(&self, backend_name: &str) -> bool {
        self.sleeping.lock().unwrap().contains(backend_name)
    }
    fn is_backend_down(&self, backend_name: &str) -> bool {
        self.down.lock().unwrap().contains(backend_name)
    }
    fn mark_backend_down(&self, backend_name: &str) {
        self.down.lock().unwrap().insert(backend_name.to_string());
    }
    fn invalidate_prompt_credits(&self, backend_names: &[String]) {
        self.credits_dropped.lock().unwrap().extend(backend_names.iter().cloned());
    }
    async fn preimport(&self, leader: &BackendSpec, _budget_s: f64) -> Value {
        self.preimports.lock().unwrap().push(leader.name.clone());
        json!({"enabled": true, "candidates": 0, "moved": 0, "cold": 0})
    }
    async fn preimport_from(&self, leader: &BackendSpec, sources: &[String], budget_s: f64) -> Value {
        let entry = format!("{}<-{}", leader.name, sources.join(","));
        self.preimports.lock().unwrap().push(entry.clone());
        let ctl = self.ctl_weak.lock().unwrap().as_ref().and_then(std::sync::Weak::upgrade);
        if let Some(ctl) = ctl {
            let states: Vec<(String, bool, bool)> = NAMES
                .iter()
                .map(|m| ((*m).to_string(), ctl.preimport_open(m), ctl.transfer_open(m)))
                .collect();
            self.preimport_open_during.lock().unwrap().push((entry, states));
        }
        let delay_ms = if leader.name == "S3" && sources == ["S1"] {
            self.preimport_delay_ms.load(Ordering::Relaxed)
        } else {
            0
        };
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        let hook = self.preimport_from_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            return hook(&leader.name, sources, budget_s);
        }
        json!({"enabled": true, "candidates": 0, "moved": 0, "cold": 0})
    }
    async fn preimport_from_fraction(
        &self,
        leader: &BackendSpec,
        sources: &[String],
        budget_s: f64,
        fraction: f64,
    ) -> Value {
        let mover = self.mover.lock().unwrap().clone();
        if let Some(mover) = mover {
            let budget = Duration::from_secs_f64(budget_s.max(0.0));
            let rep = mover
                .preimport_from_fraction(&leader.name, Some(sources), budget, fraction)
                .await;
            return serde_json::to_value(rep)
                .unwrap_or_else(|_| json!({"enabled": false, "candidates": 0, "moved": 0, "cold": 0}));
        }
        self.preimport_from(leader, sources, budget_s).await
    }
    fn log_event(&self, event: Value) {
        self.events.lock().unwrap().push(event);
    }
}

fn group_cfg() -> SwitcherConfig {
    let group = |members: &[&str], coordinator: &str| SwitchGroupConfig {
        members: members.iter().map(|m| m.to_string()).collect(),
        coordinator: coordinator.to_string(),
    };
    SwitcherConfig {
        enabled: true,
        leader: Some("S1".to_string()),
        up_stable_s: 0.0,
        calm_s: 120.0,
        prompt_calm_s: 15.0,
        backoff_s: 60.0,
        hold_max_s: 4.5,
        down_drain_s: 60.0,
        recover_hold_s: 120.0,
        recover_hold_max: 32,
        tp4_floor_mib: 16384,
        hold_s: HOLD_S,
        tp2_floor_mib: 16384,
        min_group_size: 1,
        mixed_min_group_size: 1,
        groups: Some(BTreeMap::from([
            ("T4".to_string(), group(&NAMES, "0.0.0.0:11440")),
            ("P12".to_string(), group(&["S1", "S2"], "10.254.12.1:11442")),
            ("P34".to_string(), group(&["S3", "S4"], "10.254.34.3:11444")),
        ])),
        solver: crate::solver::SolverConfig::default(),
    }
}

fn backends_on(ports: [u16; 4]) -> Vec<BackendSpec> {
    NAMES
        .iter()
        .zip(ports)
        .enumerate()
        .map(|(i, (name, port))| BackendSpec {
            name: name.to_string(),
            url: format!("http://127.0.0.1:{port}"),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port,
            box_name: format!("studio{}", i + 1),
            mem_total_gb: Some(512.0),
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        })
        .collect()
}

/// Full mesh: the device studio`a` uses to reach studio`b` is `rdma_ab`.
fn mesh_links() -> Vec<RdmaLinkConfig> {
    let mut links = Vec::new();
    for a in 1..=4 {
        for b in (a + 1)..=4 {
            links.push(RdmaLinkConfig {
                a: format!("studio{a}"),
                a_dev: format!("rdma_{a}{b}"),
                a_ip: format!("10.254.{a}{b}.{a}"),
                b: format!("studio{b}"),
                b_dev: format!("rdma_{b}{a}"),
                b_ip: format!("10.254.{a}{b}.{b}"),
                preferred: false,
            });
        }
    }
    links
}

struct Rig {
    dir: TempDir,
    fake: Arc<FakeCluster>,
    host: Arc<GroupHost>,
    now: Arc<Mutex<f64>>,
    ctl: Arc<SwitchController>,
}

impl Rig {
    fn new() -> Self {
        Self::build(group_cfg(), [1; 4], |_, _| {})
    }

    fn seeded(seed: impl FnOnce(&Path, &mut HashMap<String, FakeBox>)) -> Self {
        Self::build(group_cfg(), [1; 4], seed)
    }

    fn build(
        cfg: SwitcherConfig,
        ports: [u16; 4],
        seed: impl FnOnce(&Path, &mut HashMap<String, FakeBox>),
    ) -> Self {
        Self::build_with_topology(cfg, ports, None, seed)
    }

    fn build_with_topology(
        cfg: SwitcherConfig,
        ports: [u16; 4],
        rdma_topology: Option<Arc<crate::cluster::rdma_topology::RdmaTopologyStore>>,
        seed: impl FnOnce(&Path, &mut HashMap<String, FakeBox>),
    ) -> Self {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("switch.on"), "").unwrap();
        std::fs::write(dir.path().join("tp2.max_prompt_tokens"), "4096\n").unwrap();
        std::fs::write(dir.path().join("tp4.max_prompt_tokens"), "4096\n").unwrap();
        let mut boxes: HashMap<String, FakeBox> =
            NAMES.iter().map(|n| (n.to_string(), FakeBox::tp1())).collect();
        seed(dir.path(), &mut boxes);

        let fake = Arc::new(FakeCluster {
            layout_dir: dir.path().to_path_buf(),
            boxes: Mutex::new(boxes),
            calls: Mutex::new(Vec::new()),
            gate: Mutex::new(None),
        });
        let host = Arc::new(GroupHost::default());
        let now = Arc::new(Mutex::new(1000.0f64));
        let now_ref = now.clone();
        let clock: Clock = Arc::new(move || *now_ref.lock().unwrap());
        let mut builder = SwitchController::new(
            backends_on(ports),
            dir.path(),
            cfg,
            BTreeMap::new(),
            fake.clone(),
            Arc::new(AdmissionQueue::default()),
            host.clone(),
        )
        .with_clock(clock)
        .with_tuning(SwitchTuning {
            drain_s: 0.2,
            down_s: 0.3,
            formation_deadline_ms: 300,
            ..SwitchTuning::default()
        });
        builder = match rdma_topology {
            Some(store) => builder.with_rdma_topology(store),
            None => builder.with_rdma_links(mesh_links()),
        };
        let ctl = Arc::new(builder);
        *host.ctl_weak.lock().unwrap() = Some(Arc::downgrade(&ctl));
        Self {
            dir,
            fake,
            host,
            now,
            ctl,
        }
    }

    fn advance(&self, seconds: f64) {
        *self.now.lock().unwrap() += seconds;
    }

    async fn tick(&self) {
        within(self.ctl.tick()).await;
    }

    /// Report `sessions` active sessions and run the policy past its one hold.
    async fn settle(&self, sessions: u64) {
        self.host.active.store(sessions, Ordering::Relaxed);
        self.tick().await;
        self.advance(HOLD_S + 1.0);
        self.tick().await;
    }

    /// Fresh cluster settled into `P12` at attempt 1 and `P34` at attempt 2.
    async fn with_pairs() -> Self {
        let rig = Self::new();
        rig.settle(3).await;
        assert_eq!(rig.formed(), pairs(1, 2));
        rig.clear_calls();
        rig
    }

    fn formed(&self) -> Vec<(String, u64)> {
        self.ctl.formed_groups()
    }

    fn admitted(&self) -> Vec<&'static str> {
        NAMES.into_iter().filter(|n| self.ctl.admits(n)).collect()
    }

    fn clear_calls(&self) {
        self.fake.calls.lock().unwrap().clear();
    }

    fn calls(&self) -> Vec<Call> {
        self.fake.calls.lock().unwrap().clone()
    }

    /// Commands as `backend:cmd:n`, in send order, for the named backends.
    fn sent_to(&self, backends: &[&str]) -> Vec<String> {
        self.calls()
            .iter()
            .filter(|c| backends.contains(&c.backend.as_str()))
            .map(|c| format!("{}:{}:{}", c.backend, c.cmd, c.n))
            .collect()
    }

    fn with_box(&self, name: &str, edit: impl FnOnce(&mut FakeBox)) {
        edit(self.fake.boxes.lock().unwrap().get_mut(name).unwrap());
    }

    fn box_state(&self, name: &str) -> (String, String, Option<String>) {
        let boxes = self.fake.boxes.lock().unwrap();
        let b = &boxes[name];
        (b.mode.clone(), b.state.clone(), b.group.clone())
    }

    fn restart_ordered(&self, box_name: &str) -> bool {
        self.dir.path().join(format!("restart.{box_name}")).exists()
    }

    fn stat(&self, pointer: &str) -> Value {
        self.ctl.stats().pointer(pointer).cloned().unwrap_or(Value::Null)
    }

    fn blocker(&self, group: &str) -> Value {
        self.stat(&format!("/groups/{group}/blocker"))
    }

    fn spawn_tick(&self) -> tokio::task::JoinHandle<()> {
        let ctl = self.ctl.clone();
        tokio::spawn(async move { ctl.tick().await })
    }

    fn spawn_wait(
        &self,
        home: Option<&'static str>,
        prompt: Option<&str>,
        cancel: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> tokio::task::JoinHandle<Result<u64, String>> {
        let ctl = self.ctl.clone();
        let prompt = prompt.map(str::to_string);
        tokio::spawn(async move { ctl.wait_admission_for(home, prompt, cancel).await })
    }
}

fn pairs(n12: u64, n34: u64) -> Vec<(String, u64)> {
    vec![("P12".to_string(), n12), ("P34".to_string(), n34)]
}

fn only(group: &str, n: u64) -> Vec<(String, u64)> {
    vec![(group.to_string(), n)]
}

async fn quiesce_listeners() -> ([u16; 4], Arc<Mutex<Vec<u16>>>) {
    quiesce_listeners_then(Arc::new(|| {})).await
}

/// Four quiesce endpoints; `on_quiesce` runs before each one answers.
async fn quiesce_listeners_then(on_quiesce: Arc<dyn Fn() + Send + Sync>) -> ([u16; 4], Arc<Mutex<Vec<u16>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let hits = Arc::new(Mutex::new(Vec::new()));
    let mut ports = [0u16; 4];
    for slot in &mut ports {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        *slot = port;
        let hits = hits.clone();
        let on_quiesce = on_quiesce.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let n = s.read(&mut buf).await.unwrap_or(0);
                if String::from_utf8_lossy(&buf[..n]).starts_with("POST /v1/cache/rdma/quiesce ") {
                    hits.lock().unwrap().push(port);
                    on_quiesce();
                }
                let _ = s
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}")
                    .await;
                let _ = s.shutdown().await;
            }
        });
    }
    (ports, hits)
}

#[tokio::test]
async fn demand_policy_maps_concurrency_to_layout_under_one_hold() {
    let rig = Rig::new();

    // 0-1 concurrent generations prefer T4 (even with many idle sessions), after the hold.
    rig.host.sessions.store(10, Ordering::Relaxed);
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S - 1.0);
    rig.tick().await;
    assert!(rig.formed().is_empty());
    assert_eq!(rig.admitted(), NAMES);
    rig.advance(2.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 1));
    assert_eq!(rig.admitted(), ["S1"]);
    assert_eq!(rig.ctl.layout_mode_n(), ("tp4".to_string(), 1));
    assert_eq!(rig.stat("/active_sessions"), json!(10));
    assert_eq!(rig.stat("/active_generations"), json!(1));
    assert_eq!(rig.stat("/live_concurrency"), json!(1));

    // A change of mind inside the hold restarts it: 2 concurrent at t (2xTP2), 5 concurrent at t+20 (4xTP1).
    rig.host.active.store(2, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(20.0);
    rig.host.active.store(5, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(15.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 1), "35 s after the first change, 15 s after the second");
    rig.advance(16.0);
    rig.tick().await;
    assert!(rig.formed().is_empty(), "5+ concurrent generations run 4xTP1");
    assert_eq!(rig.admitted(), NAMES);
    assert_eq!(rig.ctl.layout_mode_n().0, "tp1");

    // 2-4 concurrent generations run both pairs.
    rig.settle(2).await;
    assert_eq!(rig.formed(), pairs(2, 3));
    assert_eq!(rig.admitted(), ["S1", "S3"]);
    assert_eq!(rig.ctl.layout_mode_n(), ("tp2".to_string(), 3));
    assert_eq!(rig.stat("/desired"), json!(["P12", "P34"]));
    rig.host.active.store(4, Ordering::Relaxed);
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(2, 3), "4 concurrent generations stay in 2xTP2");

    // 1 concurrent generation with a borrowed S4: T4 is out, the healthy disjoint pair stays, S3 serves TP1.
    // The borrow bypasses the hold.
    rig.host.active.store(1, Ordering::Relaxed);
    rig.host.parked.lock().unwrap().insert("S4".to_string());
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 2));
    assert_eq!(rig.stat("/desired"), json!(["P12"]));
    assert!(rig.ctl.admits("S1") && rig.ctl.admits("S3") && !rig.ctl.admits("S2"));
}

#[tokio::test]
async fn queued_admission_waiters_and_step_down_drain_complete_without_self_cancel() {
    let rig = Rig::new();
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));

    // Start draining T4 under 3 live concurrent generations while S1 is busy (inflight=3, active=3).
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 3);
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 1), "T4 is draining while S1 still has work");

    // As in-flight requests finish on S1 (3 -> 2 -> 1), live concurrency drops below 3,
    // yet the latched demand step-down must not self-cancel the active T4 drain.
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 2);
    rig.host.active.store(2, Ordering::Relaxed);
    rig.tick().await;
    assert_eq!(rig.stat("/desired"), json!(["P12", "P34"]), "drain must stay targeted at 2xTP2");

    // Queued admission waiters also count toward live_concurrency; neither waiter increments
    // `active` on wake, exercising the async handoff gap before generation_guard is acquired.
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig.host.active.store(1, Ordering::Relaxed);
    let w1 = rig.spawn_wait(Some("S1"), None, None);
    let w2 = rig.spawn_wait(Some("S1"), None, None);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while rig.stat("/member_waiters") != json!(2) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.stat("/member_waiters"), json!(2));
    assert_eq!(rig.stat("/live_concurrency"), json!(3));

    // S1 finishes its last in-flight request (inflight=0 and active=0); T4 releases and forms both pairs.
    rig.host.inflight.lock().unwrap().clear();
    rig.host.active.store(0, Ordering::Relaxed);
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(2, 3));
    assert!(within(w1).await.unwrap().is_ok());
    assert!(within(w2).await.unwrap().is_ok());
    assert!(
        rig.host
            .events
            .lock()
            .unwrap()
            .iter()
            .all(|e| !(e["event"] == "down_drain" && e["outcome"] == "cleared")),
        "T4 drain must never self-cancel as in-flight requests finish"
    );

    // After pairs settle and concurrency stays 0 for hold_s, auto smoothly steps back up to T4.
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(2, 3), "pairs stay settled for hold_s before stepping back up");
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 4));
}

#[tokio::test]
async fn escalating_concurrency_during_step_down_drain_tightens_without_cancelling() {
    let rig = Rig::new();
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));

    // Begin draining T4 for 2xTP2 under 3 concurrent in-flight generations.
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 3);
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 1));
    assert_eq!(rig.stat("/desired"), json!(["P12", "P34"]));

    // Two additional requests queue behind T4's drain -> live_concurrency escalates 3 -> 5 (4xTP1).
    let w1 = rig.spawn_wait(Some("S1"), None, None);
    let w2 = rig.spawn_wait(Some("S1"), None, None);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while rig.stat("/member_waiters") != json!(2) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.stat("/live_concurrency"), json!(5));

    // Next tick tightens desired to [] (4xTP1) while keeping T4 draining (never cleared).
    rig.tick().await;
    assert_eq!(rig.stat("/desired"), json!([]));
    assert!(
        rig.host
            .events
            .lock()
            .unwrap()
            .iter()
            .all(|e| !(e["event"] == "down_drain" && e["outcome"] == "cleared")),
        "escalating 3 -> 5 must tighten T4 drain rather than cancel it"
    );

    // Once S1 drains to 0, T4 releases straight into 4xTP1 and unblocks queued waiters.
    rig.host.inflight.lock().unwrap().clear();
    rig.host.active.store(0, Ordering::Relaxed);
    rig.tick().await;
    assert!(rig.formed().is_empty(), "T4 should release straight into 4xTP1");
    assert!(within(w1).await.unwrap().is_ok());
    assert!(within(w2).await.unwrap().is_ok());
}

#[tokio::test]
async fn min_group_size_2_keeps_high_concurrency_in_2xtp2_while_preserving_safety_releases() {
    let mut cfg = group_cfg();
    cfg.min_group_size = 2;
    let rig = Rig::build(cfg, [1; 4], |_, _| {});

    // 0-1 concurrent still prefers TP4.
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));
    assert_eq!(rig.ctl.layout_mode_n().0, "tp4");

    // 2, 5, and 64 concurrent all settle in 2xTP2 — never stepping down to 4xTP1 by demand.
    rig.settle(5).await;
    assert_eq!(rig.formed(), pairs(2, 3));
    assert_eq!(rig.admitted(), ["S1", "S3"]);
    assert_eq!(rig.ctl.layout_mode_n().0, "tp2");
    rig.host.active.store(64, Ordering::Relaxed);
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(2, 3), "64 concurrent must remain in 2xTP2 when min_group_size=2");

    // Safety release (borrow) and explicit manual tp1 pin still work normally.
    rig.ctl.set_manual_mode("tp1").expect("manual tp1");
    rig.tick().await;
    assert!(rig.formed().is_empty(), "manual tp1 override must still release pairs");
    rig.ctl.set_manual_mode("auto").expect("return to auto");
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(4, 5), "returning to auto with high concurrency reforms 2xTP2");
}

#[tokio::test]
async fn form_and_join_carry_group_rank_coordinator_and_devices_after_quiesce_and_drain() {
    let rig = Rig::seeded(|dir, boxes| {
        std::fs::write(dir.join("switch.n"), "10\n").unwrap();
        boxes.get_mut("S3").unwrap().hw = 15;
    });
    rig.settle(3).await;

    // One root counter: above the persisted switch.n and every observed high-water.
    assert_eq!(rig.formed(), pairs(16, 17));
    assert_eq!(std::fs::read_to_string(rig.dir.path().join("switch.n")).unwrap(), "17\n");
    for call in rig.calls() {
        assert!(
            call.switch_n_on_disk.is_some_and(|disk| disk >= call.n),
            "{call:?} was sent before its attempt was persisted"
        );
    }

    assert_eq!(
        rig.sent_to(&["S3", "S4"]),
        ["S3:drain:17", "S4:drain:17", "S3:form:17", "S4:join:17"]
    );
    let calls = rig.calls();
    let form = calls.iter().find(|c| c.backend == "S3" && c.cmd == "form").unwrap();
    assert_eq!(form.payload["group"], "P34");
    assert_eq!(form.payload["size"], 2);
    assert_eq!(form.payload["rank"], 0);
    assert_eq!(form.payload["coordinator"], "10.254.34.3:11444");
    assert_eq!(form.payload["ibv_devices"], json!([[null, "rdma_34"], ["rdma_43", null]]));
    assert!(form.payload["deadline_ms"].as_u64().unwrap() > 0);
    let join = calls.iter().find(|c| c.backend == "S4" && c.cmd == "join").unwrap();
    assert_eq!((join.payload["group"].as_str(), join.payload["rank"].as_u64()), (Some("P34"), Some(1)));
    assert_eq!(join.payload["ibv_devices"], form.payload["ibv_devices"]);

    // Drain carries n only: the group name belongs to form and join.
    let drain = calls.iter().find(|c| c.cmd == "drain").unwrap();
    assert!(drain.payload.get("group").is_none());

    // T4: S1 leads at rank 0 on its wildcard coordinator, S3 joins at rank 2.
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 18));
    let calls = rig.calls();
    let form = calls.iter().find(|c| c.cmd == "form" && c.n == 18).unwrap();
    assert_eq!((form.backend.as_str(), form.payload["size"].as_u64()), ("S1", Some(4)));
    assert_eq!(form.payload["coordinator"], "0.0.0.0:11440");
    assert_eq!(form.payload["ibv_devices"][2], json!(["rdma_31", "rdma_32", null, "rdma_34"]));
    let s3_join = calls.iter().find(|c| c.backend == "S3" && c.cmd == "join" && c.n == 18).unwrap();
    assert_eq!(s3_join.payload["rank"], 2);
    assert_eq!(
        rig.host.preimports.lock().unwrap().as_slice(),
        ["S1<-S2", "S3<-S4", "S1"],
        "a pair preimports from its own follower only, T4 from every box"
    );
}

#[tokio::test]
async fn dropping_one_hold_leaves_the_state_of_the_other_leg() {
    let rig = Rig::new();
    {
        let mut inner = rig.ctl.inner.lock().unwrap();
        let release = Reservation::ReleaseHold { group: "P12".to_string(), n: 1 };
        inner.reserved.insert("S1".to_string(), release);
        let forming = Reservation::Forming { group: "P34".to_string(), n: 2 };
        inner.reserved.insert("S3".to_string(), forming);
    }
    let release = HeldMembers::new(&rig.ctl, "P12", HoldKey::Attempt(1), Vec::new());
    let forming = HeldMembers::new(&rig.ctl, "P34", HoldKey::Attempt(2), Vec::new());
    assert_eq!(rig.stat("/state"), json!("up"));
    drop(forming);
    assert_eq!(rig.stat("/state"), json!("down"), "P12 is still held");
    drop(release);
    assert_eq!(rig.stat("/state"), json!("idle"));
}

#[tokio::test]
async fn switch_n_persist_failure_sends_nothing_and_unreadable_counter_freezes_formations() {
    // Persist failure: switch.n cannot be replaced, so no member hears about the attempt.
    let rig = Rig::new();
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    std::fs::create_dir(rig.dir.path().join("switch.n")).unwrap();
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert!(rig.calls().is_empty(), "{:?}", rig.sent_to(&NAMES));
    assert!(rig.formed().is_empty());
    assert_eq!(rig.admitted(), NAMES);
    assert_eq!(rig.stat("/reserved"), json!([]));
    assert_eq!(rig.stat("/state"), json!("idle"));
    assert_eq!(rig.stat("/history/0/outcome"), json!("switch_n"), "the lost attempt is recorded");
    assert_ne!(rig.stat("/failed"), json!(0), "and counted toward the group breaker");

    // Unreadable counter: healthy pairs are adopted and keep serving, nothing new forms.
    let rig = Rig::seeded(|dir, boxes| {
        std::fs::write(dir.join("switch.n"), "garbage\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("P12", 2, 5, "leader"));
        boxes.insert("S2".into(), FakeBox::formed("P12", 2, 5, "follower"));
        boxes.insert("S3".into(), FakeBox::formed("P34", 2, 7, "leader"));
        boxes.insert("S4".into(), FakeBox::formed("P34", 2, 7, "follower"));
    });
    rig.settle(1).await;
    assert_eq!(rig.formed(), pairs(5, 7));
    assert_eq!(rig.admitted(), ["S1", "S3"]);
    assert!(rig.calls().is_empty(), "{:?}", rig.sent_to(&NAMES));
    assert_eq!(rig.blocker("T4"), json!("off"));
}

#[tokio::test]
async fn f1_a_cache_transfer_that_takes_a_slot_before_quiesce_stops_the_formation() {
    let late_host: Arc<std::sync::OnceLock<Arc<GroupHost>>> = Arc::default();
    let slot_taker = late_host.clone();
    let (ports, _) = quiesce_listeners_then(Arc::new(move || {
        if let Some(host) = slot_taker.get() {
            host.inflight.lock().unwrap().insert("S1".to_string(), 1);
        }
    }))
    .await;
    let rig = Rig::build(group_cfg(), ports, |_, _| {});
    assert!(late_host.set(rig.host.clone()).is_ok());
    rig.host.active.store(3, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;

    assert!(rig.formed().is_empty(), "the transfer's slot was seen after quiesce");
    let sent = rig.sent_to(&["S1", "S2"]);
    assert!(
        !sent.iter().any(|c| c.contains(":drain:") || c.contains(":form:") || c.contains(":join:")),
        "no drain or formation reached the pair: {sent:?}"
    );
    assert_eq!(rig.stat("/reserved"), json!([]));
    assert_eq!(rig.blocker("P12"), json!("busy"));
    assert_eq!(rig.stat("/failed"), json!(0), "a busy member is not a formation failure");
}

#[tokio::test]
async fn f10_a_complete_pair_is_adopted_without_waiting_on_an_unrelated_box() {
    let p12_formed = |boxes: &mut HashMap<String, FakeBox>| {
        boxes.insert("S1".into(), FakeBox::formed("P12", 2, 5, "leader"));
        boxes.insert("S2".into(), FakeBox::formed("P12", 2, 5, "follower"));
    };

    // S4 does not answer. P12's own members do, so P12 serves at once.
    let rig = Rig::seeded(|_, boxes| {
        p12_formed(boxes);
        boxes.get_mut("S4").unwrap().poll_status = Some(503);
    });
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 5));
    assert_eq!(rig.admitted(), ["S1", "S3"]);
    assert_eq!(rig.sent_to(&NAMES), Vec::<String>::new());

    // A pair still waiting on its own follower is left alone: not adopted and not aborted.
    let rig = Rig::seeded(|_, boxes| {
        p12_formed(boxes);
        boxes.get_mut("S2").unwrap().poll_status = Some(503);
    });
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    assert!(rig.formed().is_empty());
    assert_eq!(rig.admitted(), ["S3", "S4"]);
    assert_eq!(rig.sent_to(&NAMES), Vec::<String>::new());
    rig.with_box("S2", |b| b.poll_status = None);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 5));
    assert_eq!(rig.admitted(), ["S1", "S3", "S4"]);
}

#[tokio::test]
async fn f10_formation_counts_only_members_seen_formed_on_the_same_poll() {
    let rig = Rig::new();
    rig.with_box("S1", |b| b.formed_polls = vec![true, false]);
    rig.with_box("S2", |b| b.formed_polls = vec![false, true]);
    rig.host.active.store(3, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;

    assert!(rig.formed().is_empty(), "S1 was last seen formed on an older poll than S2");
    let sent = rig.sent_to(&["S1", "S2"]);
    assert!(sent.ends_with(&["S1:abort:1".to_string(), "S2:abort:1".to_string()]), "{sent:?}");
}

#[tokio::test]
async fn f6_healthy_pairs_keep_serving_when_the_wider_target_cannot_form() {
    type Unfit = (&'static str, fn(&mut FakeBox));
    let unfit: [Unfit; 2] = [("low memory", |b| b.room_mib = 100), ("clock skew", |b| b.skew_ms = 5_000)];
    for (label, fault) in unfit {
        let rig = Rig::with_pairs().await;
        rig.with_box("S4", fault);
        rig.settle(1).await;
        assert_eq!(rig.formed(), pairs(1, 2), "{label}: T4 is wanted but S4 cannot join it");
        assert_eq!(rig.sent_to(&NAMES), Vec::<String>::new(), "{label}");
        assert_eq!(rig.admitted(), ["S1", "S3"], "{label}");
    }
}

#[tokio::test]
async fn f6_a_release_counts_only_a_current_report_of_plain_tp1() {
    let rig = Rig::with_pairs().await;
    rig.host.parked.lock().unwrap().insert("S4".to_string());
    let gate = rig.fake.gate("S4", "tp1");
    let tick = rig.spawn_tick();
    gate.reached().await;

    // S4 stops answering; all the router has for it is an older report that looks released.
    rig.with_box("S4", |b| b.poll_status = Some(503));
    {
        let mut inner = rig.ctl.inner.lock().unwrap();
        let cached = inner.polls.get_mut("S4").unwrap().report.as_mut().unwrap();
        cached.mode = "tp1".to_string();
        cached.state = "released".to_string();
        cached.group = None;
        cached.role = "none".to_string();
    }
    gate.open();
    within(tick).await.unwrap();

    assert!(rig.restart_ordered("studio4"), "an unanswered release is not a completed release");
    assert!(!rig.ctl.admits("S4"));
    assert!(rig.ctl.admits("S3"), "the leader answered and is plain TP1");
}

#[tokio::test]
async fn f15_members_that_agree_with_each_other_but_not_the_router_cannot_meet_the_wire_deadline() {
    for (label, skew_ms) in [("ahead", 5_000), ("behind", -12_000)] {
        let rig = Rig::seeded(|_, boxes| {
            for b in boxes.values_mut() {
                b.skew_ms = skew_ms;
            }
        });
        rig.settle(3).await;
        assert!(rig.formed().is_empty(), "{label}");
        assert_eq!(rig.sent_to(&NAMES), Vec::<String>::new(), "{label}");
        let events = rig.host.events.lock().unwrap();
        let reasons: Vec<&str> = events
            .iter()
            .filter(|e| e["event"] == "switch_skipped")
            .filter_map(|e| e["reason"].as_str())
            .collect();
        assert!(!reasons.is_empty() && reasons.iter().all(|r| *r == "skew"), "{label}: {reasons:?}");
    }
}

#[tokio::test]
async fn a_spent_attempt_counter_sends_nothing_and_never_wraps() {
    for (label, on_disk) in [("largest wire n", i64::MAX as u64), ("past the wire range", u64::MAX)] {
        let rig = Rig::seeded(|dir, _| std::fs::write(dir.join("switch.n"), format!("{on_disk}\n")).unwrap());
        rig.settle(3).await;
        assert!(rig.formed().is_empty(), "{label}");
        assert_eq!(rig.sent_to(&NAMES), Vec::<String>::new(), "{label}");
        assert_eq!(rig.blocker("P12"), json!("counter"), "{label}");
        assert_eq!(rig.admitted(), NAMES, "{label}: the boxes keep serving as TP1");
    }

    // One below the limit is the last attempt that can be sent.
    let rig = Rig::seeded(|dir, _| std::fs::write(dir.join("switch.n"), format!("{}\n", i64::MAX - 1)).unwrap());
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.settle(3).await;
    assert_eq!(rig.formed(), only("P12", i64::MAX as u64));
    assert_eq!(rig.blocker("P34"), json!("counter"));
}

#[tokio::test]
async fn f3_an_attempt_superseded_before_it_is_published_aborts_at_its_own_n() {
    type Change = (&'static str, fn(&Rig));
    let changes: [Change; 3] = [
        ("operator off", |rig| std::fs::remove_file(rig.dir.path().join("switch.on")).unwrap()),
        ("overlapping borrow", |rig| {
            rig.host.parked.lock().unwrap().insert("S2".to_string());
        }),
        ("demand moved on", |rig| rig.host.active.store(5, Ordering::Relaxed)),
    ];
    for (label, change) in changes {
        let rig = Rig::new();
        rig.host.active.store(3, Ordering::Relaxed);
        rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
        rig.tick().await;
        rig.advance(HOLD_S + 1.0);
        let gate = rig.fake.gate("S2", "join");
        let tick = rig.spawn_tick();
        gate.reached().await;
        change(&rig);
        gate.open();
        within(tick).await.unwrap();

        assert!(rig.formed().is_empty(), "{label}: {:?}", rig.formed());
        assert_eq!(
            rig.sent_to(&["S1", "S2"]),
            ["S1:drain:1", "S2:drain:1", "S1:form:1", "S2:join:1", "S1:abort:1", "S2:abort:1"],
            "{label}"
        );
        assert_eq!(rig.stat("/reserved"), json!([]), "{label}");
        assert_eq!(rig.stat("/failed"), json!(0), "{label}: standing down is no failure");
    }
}

#[tokio::test]
async fn f1_p12_forms_touching_only_s1_s2_while_s3_keeps_streaming() {
    let (ports, quiesced) = quiesce_listeners().await;
    let rig = Rig::build(group_cfg(), ports, |_, _| {});
    rig.host.active.store(3, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);

    let gate = rig.fake.gate("S1", "form");
    let tick = rig.spawn_tick();
    gate.reached().await;

    // Mid-formation: only the pair's members are held.
    assert_eq!(rig.admitted(), ["S3", "S4"]);
    assert_eq!(rig.stat("/reserved"), json!(["S1", "S2"]));
    let other_stream = within(rig.spawn_wait(Some("S3"), None, None)).await.unwrap();
    assert_eq!(other_stream, Ok(0), "a request bound for S3 is not held");
    let bound_for_pair = rig.spawn_wait(Some("S1"), None, None);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!bound_for_pair.is_finished(), "a request bound for S1 waits for the pair");
    assert_eq!(rig.stat("/member_waiters"), json!(1));

    gate.open();
    within(tick).await.unwrap();
    assert!(within(bound_for_pair).await.unwrap().is_ok());

    // P12 committed; P34 waits for S3's stream instead of interrupting it.
    assert_eq!(rig.formed(), only("P12", 1));
    assert_eq!(rig.admitted(), ["S1", "S3", "S4"]);
    assert_eq!(rig.blocker("P34"), json!("busy"));
    assert_eq!(rig.sent_to(&["S3", "S4"]), Vec::<String>::new());
    assert_eq!(
        rig.sent_to(&["S1", "S2"]),
        ["S1:drain:1", "S2:drain:1", "S1:form:1", "S2:join:1"]
    );
    let mut quiesced_ports = quiesced.lock().unwrap().clone();
    quiesced_ports.sort_unstable();
    let mut pair_ports = vec![ports[0], ports[1]];
    pair_ports.sort_unstable();
    assert_eq!(quiesced_ports, pair_ports, "quiesce reaches the target members only");

    // An abort of the pair's attempt stays inside the pair too.
    let rig = Rig::new();
    rig.host.active.store(3, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.with_box("S2", |b| {
        b.fail.insert("join");
    });
    rig.settle(3).await;
    assert!(rig.formed().is_empty());
    assert_eq!(rig.sent_to(&["S3", "S4"]), Vec::<String>::new());
    assert!(rig.sent_to(&["S1", "S2"]).ends_with(&["S1:abort:1".to_string(), "S2:abort:1".to_string()]));
    assert_eq!(rig.admitted(), NAMES);
}

#[tokio::test]
async fn f3_abort_during_form_never_routes_the_uncommitted_group_and_fences_late_joins() {
    let rig = Rig::new();
    rig.host.active.store(3, Ordering::Relaxed);
    rig.with_box("S2", |b| {
        b.fail.insert("join");
    });
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);

    let gate = rig.fake.gate("S2", "join");
    let tick = rig.spawn_tick();
    gate.reached().await;
    // S1 already answered `form` and reports formed/leader, but the group is not committed.
    assert_eq!(rig.box_state("S1").1, "formed");
    assert!(!rig.ctl.admits("S1") && !rig.ctl.admits("S2"));
    assert!(rig.formed().is_empty());
    gate.open();
    within(tick).await.unwrap();

    assert_eq!(rig.formed(), only("P34", 2), "the disjoint pair still forms");
    assert_eq!(
        rig.sent_to(&["S1", "S2"]),
        ["S1:drain:1", "S2:drain:1", "S1:form:1", "S2:join:1", "S1:abort:1", "S2:abort:1"]
    );
    assert_eq!(rig.box_state("S1"), ("tp1".to_string(), "aborted".to_string(), None));
    assert!(rig.ctl.admits("S1") && rig.ctl.admits("S2"), "aborted members reopen as verified TP1");
    assert_eq!(rig.blocker("P12"), json!("backoff"));

    // The attempt is fenced at the box: a late join for attempt 1 is refused.
    rig.with_box("S2", |b| b.fail.clear());
    let s2 = backends_on([1; 4]).remove(1);
    let late = json!({"n": 1, "group": "P12", "size": 2, "rank": 1});
    let (status, _, _) = rig
        .fake
        .call(&s2, "POST", "/v1/internal/join", Some(&late), Duration::from_secs(1))
        .await;
    assert_eq!(status, 409);
    assert_eq!(rig.box_state("S2").0, "tp1");

    // Abort during drain: nothing is asked to form.
    let rig = Rig::new();
    rig.with_box("S4", |b| {
        b.fail.insert("drain");
    });
    rig.settle(3).await;
    assert_eq!(rig.formed(), only("P12", 1));
    assert_eq!(rig.sent_to(&["S3", "S4"]), ["S3:drain:2", "S4:drain:2", "S3:abort:2", "S4:abort:2"]);
}

#[tokio::test]
async fn f4_follower_death_closes_only_its_pair_and_restarts_the_poisoned_leader() {
    let rig = Rig::with_pairs().await;
    rig.with_box("S2", |b| b.dead = true);
    rig.with_box("S1", |b| b.poisoned_by_abort = true);

    rig.tick().await;
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(1, 2), "two missed polls are not a fault yet");
    rig.tick().await;
    assert_eq!(rig.formed(), only("P34", 2));
    assert_eq!(rig.sent_to(&["S1"]), ["S1:abort:1"], "aborted at P12's own attempt, not P34's");
    assert_eq!(rig.sent_to(&["S3", "S4"]), Vec::<String>::new());
    assert!(rig.ctl.admits("S3"));
    assert!(!rig.ctl.admits("S1") && !rig.ctl.admits("S2"));

    // Reconcile: the poisoned leader restarts now, the silent follower once the abort has gone unanswered.
    rig.tick().await;
    assert!(rig.restart_ordered("studio1"));
    assert!(!rig.restart_ordered("studio2"));
    rig.advance(3.0);
    rig.tick().await;
    assert!(rig.restart_ordered("studio2"));
    assert!(!rig.restart_ordered("studio3") && !rig.restart_ordered("studio4"));
    assert_eq!(rig.formed(), only("P34", 2));
    assert_eq!(rig.sent_to(&["S3", "S4"]), Vec::<String>::new());
}

#[tokio::test]
async fn f5_leader_death_or_wedge_never_routes_the_follower() {
    // Death: the leader stops answering.
    let rig = Rig::with_pairs().await;
    rig.with_box("S3", |b| b.dead = true);
    for _ in 0..2 {
        rig.tick().await;
        assert!(!rig.ctl.admits("S4"), "a follower is never a destination");
    }
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1));
    assert_eq!(rig.sent_to(&["S4"]), ["S4:abort:2"]);
    assert_eq!(rig.sent_to(&["S1", "S2"]), Vec::<String>::new());
    rig.tick().await;
    assert!(rig.ctl.admits("S4"), "the follower reopens once it reports verified TP1");
    assert!(!rig.ctl.admits("S3"));

    // Wedge: the watchdog reports the pair leader stalled.
    let rig = Rig::with_pairs().await;
    let observed = rig.ctl.stall_scope("S3").expect("S3 leads a formed pair");
    assert_eq!(observed, StallScope::Group { name: "P34".to_string(), n: 2 });
    assert!(
        matches!(rig.ctl.stall_scope("S4"), Some(StallScope::Member { .. })),
        "a stalled follower takes no group down"
    );
    assert_ne!(
        rig.ctl.member_stalled_async("S3", observed, "progress stalled", || {}).await,
        StallHandled::Stale
    );
    assert!(rig.restart_ordered("studio3"));
    assert_eq!(rig.formed(), only("P12", 1));
    assert_eq!(rig.sent_to(&["S3", "S4"]), ["S3:abort:2", "S4:abort:2"]);
    assert_eq!(rig.sent_to(&["S1", "S2"]), Vec::<String>::new());
    assert!(rig.ctl.admits("S1"));

    // A stall reported for an attempt that is gone tears nothing down.
    let stale = StallScope::Group { name: "P12".to_string(), n: 7 };
    let acted = AtomicBool::new(false);
    let mark = || acted.store(true, Ordering::Relaxed);
    assert_eq!(
        rig.ctl.member_stalled_async("S1", stale, "progress stalled", mark).await,
        StallHandled::Stale
    );
    assert!(!acted.load(Ordering::Relaxed), "a stale stall runs none of the caller's side effects");
    assert_eq!(rig.formed(), only("P12", 1));
    assert!(!rig.restart_ordered("studio1"));
}

type MidSample = Box<dyn Fn() + Send + Sync>;

/// A backend with one request in flight whose progress counter never moves.
struct StuckSampler {
    now: Arc<Mutex<f64>>,
    /// Runs while a sample is being taken, to change the layout under it.
    mid_sample: Mutex<Option<MidSample>>,
}

impl StuckSampler {
    fn new(rig: &Rig) -> Arc<Self> {
        Arc::new(Self {
            now: rig.now.clone(),
            mid_sample: Mutex::new(None),
        })
    }
}

impl crate::types::SamplerApi for StuckSampler {
    fn snapshot(&self) -> Value {
        json!({})
    }
    fn node_metrics(&self, _box_name: &str) -> Option<crate::types::NodeMetrics> {
        None
    }
    fn raw_progress(&self, _backend_name: &str) -> Option<crate::types::RawProgressCounters> {
        if let Some(change_layout) = self.mid_sample.lock().unwrap().take() {
            change_layout();
        }
        Some(crate::types::RawProgressCounters {
            fetched_at: *self.now.lock().unwrap(),
            inflight: 1,
            prefilling: 0,
            progress_sum: 42,
        })
    }
}

#[derive(Default)]
struct WatchdogEffects {
    marked_down: Mutex<Vec<String>>,
    before_mark: Mutex<Option<MidSample>>,
}

impl crate::cluster::watchdog::WatchdogHost for WatchdogEffects {
    fn mark_down(&self, backend_name: &str) {
        if let Some(before_mark) = self.before_mark.lock().unwrap().take() {
            before_mark();
        }
        self.marked_down.lock().unwrap().push(backend_name.to_string());
    }
    fn log_event(&self, _event: Value) {}
}

impl WatchdogEffects {
    fn marked_down(&self) -> Vec<String> {
        self.marked_down.lock().unwrap().clone()
    }
}

fn watchdog_on_s1(
    rig: &Rig,
    sampler: Arc<StuckSampler>,
) -> (Arc<crate::cluster::watchdog::ProgressWatchdog>, Arc<WatchdogEffects>) {
    watchdog_on(rig, "S1", sampler)
}

/// The real watchdog over one backend, with a 120 s stall limit on the rig's clock.
fn watchdog_on(
    rig: &Rig,
    name: &str,
    sampler: Arc<StuckSampler>,
) -> (Arc<crate::cluster::watchdog::ProgressWatchdog>, Arc<WatchdogEffects>) {
    let watched = BackendSpec {
        name: name.to_string(),
        url: "http://127.0.0.1:1".to_string(),
        scheme: "http".to_string(),
        host: "127.0.0.1".to_string(),
        port: 1,
        box_name: name.replace('S', "studio"),
        mem_total_gb: Some(512.0),
        chip: None,
        cpu_cores: None,
        gpu_cores: None,
    };
    let clock_now = rig.now.clone();
    let effects = Arc::new(WatchdogEffects::default());
    let wd = crate::cluster::watchdog::ProgressWatchdog::new(
        vec![watched],
        rig.dir.path(),
        BTreeMap::new(),
        crate::types::WatchdogConfig {
            enabled: true,
            poll_s: 5.0,
            stall_s: 120.0,
            prefill_stall_s: 300.0,
        },
        Some(sampler),
        Some(rig.ctl.clone()),
        effects.clone(),
        None,
    )
    .with_clock(Arc::new(move || *clock_now.lock().unwrap()))
    .with_http_fallback(false);
    (Arc::new(wd), effects)
}

#[tokio::test]
async fn f9_a_watchdog_stall_seen_on_p12_cannot_retire_the_t4_that_replaced_it() {
    let rig = Rig::with_pairs().await;
    let (wd, effects) = watchdog_on_s1(&rig, StuckSampler::new(&rig));

    // No sessions: the pairs give way to T4 once the hold has passed.
    rig.host.active.store(0, Ordering::Relaxed);
    rig.tick().await;
    assert!(wd.check_once().await.is_empty());
    rig.advance(121.0);

    // The watchdog sees S1 stalled as P12's leader while a tick is already replacing the layout.
    let gate = rig.fake.gate("S1", "tp1");
    let tick = rig.spawn_tick();
    gate.reached().await;
    let watchdog = wd.clone();
    let stall = tokio::spawn(async move { watchdog.check_once().await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!stall.is_finished(), "the stall report waits for the transition");
    gate.open();
    within(tick).await.unwrap();
    assert!(within(stall).await.unwrap().is_empty(), "the stall belonged to an attempt that is gone");

    assert_eq!(rig.formed(), only("T4", 3), "the old P12 stall cannot touch the new T4");
    assert_eq!(effects.marked_down(), Vec::<String>::new(), "nothing is marked down for a stale stall");
    assert!(!rig.restart_ordered("studio1"));
    assert!(!rig.sent_to(&NAMES).iter().any(|c| c.contains(":abort:")));
}

#[tokio::test]
async fn f9_stall_time_is_counted_within_one_attempt_only() {
    let rig = Rig::with_pairs().await;
    let (wd, effects) = watchdog_on_s1(&rig, StuckSampler::new(&rig));

    // S1's counter sits at 42 under P12. The layout then moves on to T4.
    rig.host.active.store(0, Ordering::Relaxed);
    rig.tick().await;
    assert!(wd.check_once().await.is_empty());
    rig.advance(121.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 3));

    // The first sample on T4 reads the same 42. It starts T4's history: P12's time is not T4's.
    assert!(wd.check_once().await.is_empty());
    assert_eq!(rig.formed(), only("T4", 3));
    assert_eq!(effects.marked_down(), Vec::<String>::new());
    assert!(!rig.restart_ordered("studio1"));

    // A stall that lasts the whole limit on T4 itself is still acted on.
    rig.advance(121.0);
    assert_eq!(wd.check_once().await, ["S1"]);
    assert!(rig.formed().is_empty());
    assert_eq!(effects.marked_down(), ["S1"]);
    assert!(rig.restart_ordered("studio1"));
}

#[tokio::test]
async fn f9_a_tp1_stall_verdict_is_dropped_when_the_box_formed_before_it_could_act() {
    // P34 serves. S1 is plain TP1 with a request that stopped making progress.
    let rig = Rig::new();
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig.settle(3).await;
    assert_eq!(rig.formed(), only("P34", 1));
    let (wd, effects) = watchdog_on_s1(&rig, StuckSampler::new(&rig));
    assert!(wd.check_once().await.is_empty());

    // The request goes away and one session is left, so the next tick wants T4.
    rig.host.inflight.lock().unwrap().clear();
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(121.0);

    // The tick is releasing P34 and has not touched S1 yet when the watchdog reaches its verdict.
    let gate = rig.fake.gate("S3", "tp1");
    let tick = rig.spawn_tick();
    gate.reached().await;
    let watchdog = wd.clone();
    let stall = tokio::spawn(async move { watchdog.check_once().await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!stall.is_finished(), "the verdict waits for the transition instead of acting beside it");
    assert_eq!(effects.marked_down(), Vec::<String>::new());
    gate.open();
    within(tick).await.unwrap();
    assert_eq!(rig.formed(), only("T4", 2));

    assert!(within(stall).await.unwrap().is_empty(), "S1 leads T4 now: the TP1 verdict is not about it");
    assert_eq!(effects.marked_down(), Vec::<String>::new());
    assert!(!rig.restart_ordered("studio1"));
    assert_eq!(rig.formed(), only("T4", 2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn f9_a_formation_waits_for_a_tp1_stall_verdict_that_is_being_applied() {
    let rig = Rig::new();
    rig.settle(5).await;
    let (wd, effects) = watchdog_on_s1(&rig, StuckSampler::new(&rig));
    assert!(wd.check_once().await.is_empty());
    rig.advance(121.0);

    // The watchdog is held at the moment it marks S1 down.
    let reached = Arc::new(tokio::sync::Semaphore::new(0));
    let notify = reached.clone();
    let (resume, paused) = std::sync::mpsc::channel();
    let paused = Mutex::new(paused);
    *effects.before_mark.lock().unwrap() = Some(Box::new(move || {
        notify.add_permits(1);
        paused.lock().unwrap().recv_timeout(Duration::from_secs(3)).unwrap();
    }));
    let stall = tokio::spawn(async move { wd.check_once().await });
    within(reached.acquire()).await.unwrap().forget();

    // The stuck request is gone and one session is left: a tick wants T4 over S1 right now.
    rig.host.active.store(1, Ordering::Relaxed);
    let tick = rig.spawn_tick();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!tick.is_finished(), "no layout change starts while the verdict is being applied");
    assert!(rig.formed().is_empty());
    assert!(rig.sent_to(&NAMES).is_empty());

    resume.send(()).unwrap();
    assert_eq!(within(stall).await.unwrap(), ["S1"]);
    assert!(rig.restart_ordered("studio1"), "S1 was plain TP1 for the whole verdict");
    within(tick).await.unwrap();
}

#[tokio::test]
async fn f9_a_stall_on_a_box_that_keeps_its_role_is_still_acted_on() {
    // Plain TP1: 5+ concurrent generations want no group.
    let rig = Rig::new();
    rig.settle(5).await;
    assert!(rig.formed().is_empty());
    let (wd, effects) = watchdog_on_s1(&rig, StuckSampler::new(&rig));
    assert!(wd.check_once().await.is_empty());
    rig.advance(121.0);
    rig.tick().await;
    assert_eq!(wd.check_once().await, ["S1"]);
    assert_eq!(effects.marked_down(), ["S1"]);
    assert!(rig.restart_ordered("studio1"));

    // A follower: the box is restarted, and the stall itself takes no group down.
    let rig = Rig::with_pairs().await;
    let (wd, effects) = watchdog_on(&rig, "S2", StuckSampler::new(&rig));
    assert!(wd.check_once().await.is_empty());
    rig.advance(121.0);
    assert_eq!(wd.check_once().await, ["S2"]);
    assert_eq!(effects.marked_down(), ["S2"]);
    assert!(rig.restart_ordered("studio2"));
    assert_eq!(rig.formed(), pairs(1, 2));
}

/// Whether a stall seen on `name` in the role `seen` is still acted on.
async fn still_acted_on(rig: &Rig, name: &str, seen: Option<StallScope>) -> bool {
    let acted = AtomicBool::new(false);
    let act = || acted.store(true, Ordering::Relaxed);
    let handled = within(rig.ctl.member_stalled_async(name, seen.unwrap(), "progress stalled", act)).await;
    let owned = handled != StallHandled::Stale;
    assert_eq!(owned, acted.load(Ordering::Relaxed));
    owned
}

#[tokio::test]
async fn f9_every_role_change_retires_what_was_seen_on_the_box_before_it() {
    // Reserved for P12: S2 has been drained, so what was seen on it in TP1 is over.
    let rig = Rig::new();
    let plain = rig.ctl.stall_scope("S2");
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    let gate = rig.fake.gate("S1", "drain");
    let tick = rig.spawn_tick();
    gate.reached().await;
    let reserved = rig.ctl.stall_scope("S2");
    assert!(rig.formed().is_empty());
    assert_ne!(reserved, plain);
    gate.open();
    within(tick).await.unwrap();

    // Formed, as P12's follower.
    assert_eq!(rig.formed(), pairs(1, 2));
    let follower = rig.ctl.stall_scope("S2");
    assert_ne!(follower, reserved);
    assert!(!still_acted_on(&rig, "S2", plain).await);

    // Draining for a release, then released back to TP1.
    rig.host.active.store(5, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    let gate = rig.fake.gate("S1", "tp1");
    let tick = rig.spawn_tick();
    gate.reached().await;
    let draining = rig.ctl.stall_scope("S2");
    assert_ne!(draining, follower);
    gate.open();
    within(tick).await.unwrap();
    assert!(rig.formed().is_empty());
    assert!(!still_acted_on(&rig, "S2", draining).await);
    assert!(still_acted_on(&rig, "S2", rig.ctl.stall_scope("S2")).await);

    // Fallen with its group: P34's leader stalls and takes S4 down with it.
    let rig = Rig::with_pairs().await;
    let follower = rig.ctl.stall_scope("S4");
    assert!(still_acted_on(&rig, "S3", rig.ctl.stall_scope("S3")).await);
    assert_eq!(rig.formed(), only("P12", 1));
    assert!(!still_acted_on(&rig, "S4", follower).await);

    // Adopted: the router starts beside a pair that is already serving.
    let rig = Rig::seeded(|_, boxes| {
        boxes.insert("S1".into(), FakeBox::formed("P12", 2, 5, "leader"));
        boxes.insert("S2".into(), FakeBox::formed("P12", 2, 5, "follower"));
    });
    let unknown = rig.ctl.stall_scope("S2");
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 5));
    assert!(!still_acted_on(&rig, "S2", unknown).await);
}

#[tokio::test]
async fn f9_a_sample_taken_across_a_layout_change_is_dropped() {
    // S1 is plain TP1 and leads nothing; 5+ concurrent generations want no group.
    let rig = Rig::new();
    rig.settle(5).await;
    assert!(rig.formed().is_empty());
    let sampler = StuckSampler::new(&rig);
    let (wd, effects) = watchdog_on_s1(&rig, sampler.clone());
    assert!(wd.check_once().await.is_empty());
    rig.advance(121.0);

    // While the next sample is in flight, S1 becomes P12's leader at attempt 5.
    let ctl = rig.ctl.clone();
    *sampler.mid_sample.lock().unwrap() = Some(Box::new(move || {
        ctl.inner.lock().unwrap().formed_mut().unwrap().insert("P12".to_string(), 5);
    }));
    assert!(wd.check_once().await.is_empty());
    assert_eq!(effects.marked_down(), Vec::<String>::new(), "the sample describes neither layout");
    assert!(!rig.restart_ordered("studio1"));
    assert_eq!(rig.formed(), only("P12", 5));

    // The history starts over on the new attempt.
    assert!(wd.check_once().await.is_empty());
    assert_eq!(effects.marked_down(), Vec::<String>::new());
}

#[tokio::test]
async fn f9_a_refused_release_aborts_at_the_attempt_it_owns() {
    let rig = Rig::with_pairs().await;
    rig.with_box("S3", |b| {
        b.fail.insert("tp1");
    });
    rig.host.parked.lock().unwrap().insert("S4".to_string());
    let gate = rig.fake.gate("S3", "tp1");
    let tick = rig.spawn_tick();
    gate.reached().await;

    // A newer report for S4 lands in the cache while the release is in flight.
    rig.ctl.inner.lock().unwrap().polls.get_mut("S4").unwrap().report.as_mut().unwrap().n = 9;
    gate.open();
    within(tick).await.unwrap();

    let sent = rig.sent_to(&["S3", "S4"]);
    assert_eq!(sent, ["S3:tp1:2", "S3:abort:2", "S4:abort:2"], "{sent:?}");
}

#[tokio::test]
async fn f6_t4_is_reached_through_tp1_and_a_lingering_link_blocks_it() {
    let rig = Rig::with_pairs().await;
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(1, 2), "the hold keeps the pairs");
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 3));
    assert_eq!(rig.admitted(), ["S1"]);
    let sent = rig.sent_to(&NAMES);
    let at = |needle: &str| sent.iter().position(|c| c == needle).unwrap_or_else(|| panic!("{needle} in {sent:?}"));
    assert!(at("S1:tp1:1") < at("S1:drain:3"), "P12 is released at its own attempt first");
    assert!(at("S3:tp1:2") < at("S1:drain:3"), "P34 is released at its own attempt first");
    assert!(at("S4:drain:3") < at("S1:form:3"));

    // Lingering link: S2 never leaves P12, so T4 must not form over it.
    let rig = Rig::with_pairs().await;
    rig.with_box("S2", |b| b.ignores_release = true);
    rig.settle(1).await;
    assert!(rig.formed().is_empty());
    assert_eq!(rig.sent_to(&NAMES).iter().filter(|c| c.contains(":form:")).count(), 0);
    assert!(rig.restart_ordered("studio2"), "recovery is ordered for the lingering box");
    assert!(rig.host.down.lock().unwrap().contains("S2"));
    assert_eq!(rig.blocker("T4"), json!("box"));
    assert!(rig.ctl.admits("S1") && rig.ctl.admits("S3") && rig.ctl.admits("S4"));
}

#[tokio::test]
async fn f7_failed_t4_after_pairs_release_reopens_verified_tp1_without_reforming_pairs() {
    let rig = Rig::with_pairs().await;
    rig.with_box("S4", |b| {
        b.fail.insert("join");
    });
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    let started = Instant::now();
    rig.tick().await;
    assert!(started.elapsed() < Duration::from_secs_f64(4.5), "inside the request-hold budget");

    assert!(rig.formed().is_empty());
    assert_eq!(rig.admitted(), NAMES, "every box is back to verified TP1");
    let aborts: Vec<String> = rig.sent_to(&NAMES).into_iter().filter(|c| c.contains(":abort:")).collect();
    assert_eq!(aborts, ["S1:abort:3", "S2:abort:3", "S3:abort:3", "S4:abort:3"]);

    // The desired layout is still T4, so the pairs do not reform in the gap.
    assert_eq!(rig.stat("/desired"), json!(["T4"]));
    rig.clear_calls();
    rig.tick().await;
    rig.advance(10.0);
    rig.tick().await;
    assert!(rig.formed().is_empty());
    assert!(rig.calls().is_empty(), "{:?}", rig.sent_to(&NAMES));
    assert_eq!(rig.blocker("T4"), json!("backoff"));
}

/// A two second hold on this rig: 0.7 s is set aside for a rollback, the rest is work time.
/// A formation needs 0.4 s of it and the drain before it at least 0.5 s.
fn two_second_hold() -> SwitcherConfig {
    SwitcherConfig {
        hold_max_s: 2.0,
        ..group_cfg()
    }
}

#[tokio::test]
async fn f7_a_formation_that_no_longer_fits_the_shared_hold_waits_for_the_next_tick() {
    let rig = Rig::build(two_second_hold(), [1; 4], |_, _| {});
    rig.settle(3).await;
    assert_eq!(rig.formed(), pairs(1, 2));
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.clear_calls();

    // P12's release takes a second. T4 needs P12's boxes, so it works to that hold.
    let gate = rig.fake.gate("S1", "tp1");
    let tick = rig.spawn_tick();
    gate.reached().await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    gate.open();
    within(tick).await.unwrap();

    assert!(rig.formed().is_empty());
    assert_eq!(rig.admitted(), NAMES, "every box reopened as verified TP1");
    let sent = rig.sent_to(&NAMES);
    assert!(sent.iter().all(|c| c.contains(":tp1:")), "only the releases went out: {sent:?}");
    assert_eq!(rig.stat("/reserved"), json!([]));
    assert_eq!(rig.stat("/failed"), json!(0), "a deferred leg is not a failure");
    assert_eq!(rig.stat("/desired"), json!(["T4"]));
    assert_eq!(rig.blocker("T4"), Value::Null, "nothing backs the group off");
    let deferred = rig
        .host
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|e| e["event"] == "switch_deferred" && e["group"] == "T4")
        .count();
    assert_eq!(deferred, 1);

    // The next tick opens a hold of its own.
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 3));
}

/// A quiesce hook whose first call blocks for `ms`. The sleep is a floor on the time the
/// formation spends in quiesce, so what it leaves of the hold has a known ceiling.
fn slow_first_quiesce(ms: u64) -> Arc<dyn Fn() + Send + Sync> {
    let first_call = AtomicBool::new(true);
    Arc::new(move || {
        if first_call.swap(false, Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(ms));
        }
    })
}

#[tokio::test]
async fn f7_a_slow_step_inside_the_hold_stands_the_formation_down_before_the_drain() {
    let (ports, _) = quiesce_listeners_then(slow_first_quiesce(1000)).await;
    let rig = Rig::build(two_second_hold(), ports, |_, _| {});
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;

    assert!(rig.formed().is_empty());
    assert_eq!(
        rig.sent_to(&NAMES),
        ["S1:abort:1", "S2:abort:1", "S3:abort:1", "S4:abort:1"],
        "quiesce used up the time the formation needed, so no drain was sent"
    );
    assert_eq!(rig.admitted(), NAMES);
    assert_eq!(rig.stat("/reserved"), json!([]));
    assert_eq!(rig.stat("/failed"), json!(0));
    assert_eq!(rig.blocker("T4"), Value::Null);

    rig.clear_calls();
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 2));

    // Quiesce leaves less than a drain needs to answer: the drain is not sent and nothing fails.
    let (ports, _) = quiesce_listeners_then(slow_first_quiesce(600)).await;
    let rig = Rig::build(two_second_hold(), ports, |_, _| {});
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert!(rig.formed().is_empty());
    assert_eq!(rig.sent_to(&NAMES), ["S1:abort:1", "S2:abort:1", "S3:abort:1", "S4:abort:1"]);
    assert_eq!(rig.stat("/failed"), json!(0));
    assert_eq!(rig.blocker("T4"), Value::Null);

    // A drain that answers late leaves no room for the formation deadline: form is never sent.
    let rig = Rig::build(two_second_hold(), [1; 4], |_, _| {});
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    let gate = rig.fake.gate("S1", "drain");
    let tick = rig.spawn_tick();
    gate.reached().await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    gate.open();
    within(tick).await.unwrap();
    let sent = rig.sent_to(&NAMES);
    assert!(!sent.iter().any(|c| c.contains(":form:") || c.contains(":join:")), "{sent:?}");
    assert_eq!(sent.iter().filter(|c| c.contains(":abort:1")).count(), 4, "{sent:?}");
    assert!(rig.formed().is_empty());
    assert_eq!(rig.admitted(), NAMES);
    assert_eq!(rig.stat("/failed"), json!(0));
}

#[tokio::test]
async fn f7_a_grouped_drain_carries_no_wall_deadline_for_a_skewed_box_to_refuse() {
    let ahead_100ms = |_: &Path, boxes: &mut HashMap<String, FakeBox>| {
        for b in boxes.values_mut() {
            b.skew_ms = 100;
        }
    };
    let drains = |rig: &Rig| -> Vec<Value> {
        rig.calls().into_iter().filter(|c| c.cmd == "drain").map(|c| c.payload).collect()
    };

    // Every box runs 100 ms ahead of the router, which preflight allows.
    let rig = Rig::build(group_cfg(), [1; 4], ahead_100ms);
    rig.settle(3).await;
    assert_eq!(rig.formed(), pairs(1, 2));
    assert_eq!(drains(&rig).len(), 4);
    for payload in drains(&rig) {
        assert!(payload.get("deadline_ms").is_none(), "{payload}");
        assert_eq!(payload["wait_ms"], json!(200));
    }

    // 1.7 s leaves the drain a wait window of at most 100 ms. A wall deadline that short is
    // already past on these boxes; the wait alone is not theirs to refuse.
    let mut cfg = group_cfg();
    cfg.hold_max_s = 1.7;
    let rig = Rig::build(cfg, [1; 4], ahead_100ms);
    rig.settle(3).await;
    assert_eq!(rig.stat("/failed"), json!(0));
    for payload in drains(&rig) {
        assert!(payload.get("deadline_ms").is_none(), "{payload}");
        assert!(payload["wait_ms"].as_u64().is_some_and(|ms| ms <= 100), "{payload}");
    }

    // A hold with no room for the drain's answer never sends one, so no failure is charged.
    let mut cfg = group_cfg();
    cfg.hold_max_s = 1.5;
    let rig = Rig::build(cfg, [1; 4], ahead_100ms);
    rig.settle(3).await;
    assert_eq!(rig.stat("/failed"), json!(0));
    assert!(rig.calls().is_empty());
    assert_eq!(rig.blocker("P12"), json!("budget"));
}

#[tokio::test]
async fn f7_a_hold_too_short_for_one_formation_blocks_it_by_name() {
    let mut cfg = group_cfg();
    cfg.hold_max_s = 1.0;
    let rig = Rig::build(cfg, [1; 4], |_, _| {});
    rig.settle(3).await;
    assert!(rig.formed().is_empty());
    assert!(rig.calls().is_empty());
    assert_eq!(rig.blocker("P12"), json!("budget"));
}

#[tokio::test]
async fn f16_a_drain_on_another_pair_does_not_stretch_a_hold_on_this_one() {
    let rig = Rig::new();
    rig.host.active.store(3, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1));

    // P12 must release for a borrow but is mid-stream, so it drains. P34 starts to form.
    rig.host.inflight.lock().unwrap().remove("S3");
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig.host.parked.lock().unwrap().insert("S2".to_string());
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    let gate = rig.fake.gate("S3", "form");
    let tick = rig.spawn_tick();
    gate.reached().await;
    assert_eq!(rig.formed(), only("P12", 1), "P12 is still draining");

    let drain_wait = rig.ctl.admission.down_drain_wait_s();
    assert!(drain_wait > 4.5);
    assert_eq!(
        rig.ctl.member_wait_budget(Some("S3"), false),
        Some(4.5),
        "S3 is held for P34's own formation"
    );
    assert_eq!(
        rig.ctl.member_wait_budget(Some("S1"), true),
        Some(drain_wait),
        "a TP1-only request for S1 waits out its own group's drain"
    );
    gate.open();
    within(tick).await.unwrap();

    // P34 serves now. A TP1-only request for S3 waits on P34, which is not the pair draining.
    assert_eq!(rig.formed(), pairs(1, 2));
    assert_eq!(rig.ctl.member_wait_budget(Some("S3"), true), Some(4.5));
}

#[tokio::test]
async fn f9_stale_watcher_and_stale_abort_cannot_reach_a_newer_group() {
    let rig = Rig::with_pairs().await;
    rig.settle(5).await;
    assert!(rig.formed().is_empty());
    rig.settle(3).await;
    assert_eq!(rig.formed(), pairs(3, 4));
    rig.clear_calls();

    // A watcher that observed P12 at attempt 1 no longer owns it.
    assert!(!rig.ctl.fall_group_owned("P12", 1, "old watcher").await);
    assert_eq!(rig.formed(), pairs(3, 4));
    assert!(rig.calls().is_empty());

    // P12 falls at its own attempt 3, never at the root counter's 4.
    assert!(rig.ctl.fall_group_owned("P12", 3, "fault").await);
    assert_eq!(rig.sent_to(&NAMES), ["S1:abort:3", "S2:abort:3"]);
    assert_eq!(rig.formed(), only("P34", 4));
    assert!(rig.ctl.admits("S3"));

    // The box fences an abort from an older attempt.
    let s3 = backends_on([1; 4]).remove(2);
    let (status, body, _) = rig
        .fake
        .call(&s3, "POST", "/v1/internal/abort", Some(&json!({"n": 2})), Duration::from_secs(1))
        .await;
    assert_eq!((status, body.unwrap()["reason"].as_str()), (409, Some("stale")));
    assert_eq!(rig.box_state("S3").1, "formed");
}

#[tokio::test]
async fn f10_router_restart_adopts_pairs_independently_at_different_attempts() {
    let seed_pairs = |boxes: &mut HashMap<String, FakeBox>| {
        boxes.insert("S1".into(), FakeBox::formed("P12", 2, 5, "leader"));
        boxes.insert("S2".into(), FakeBox::formed("P12", 2, 5, "follower"));
        boxes.insert("S3".into(), FakeBox::formed("P34", 2, 7, "leader"));
        boxes.insert("S4".into(), FakeBox::formed("P34", 2, 7, "follower"));
    };

    let rig = Rig::seeded(|dir, boxes| {
        std::fs::write(dir.join("switch.n"), "7\n").unwrap();
        seed_pairs(boxes);
    });
    rig.host.active.store(3, Ordering::Relaxed);
    for _ in 0..3 {
        rig.tick().await;
        rig.advance(HOLD_S);
    }
    assert_eq!(rig.formed(), pairs(5, 7));
    assert_eq!(rig.admitted(), ["S1", "S3"]);
    assert_eq!(rig.ctl.layout_mode_n(), ("tp2".to_string(), 7));
    assert!(rig.calls().is_empty(), "no teardown: {:?}", rig.sent_to(&NAMES));
    assert_eq!(rig.stat("/mixed_falls"), json!(0));

    // Roles must be exact: a P34 whose members both claim leader is not adopted.
    let rig = Rig::seeded(|_, boxes| {
        seed_pairs(boxes);
        boxes.insert("S4".into(), FakeBox::formed("P34", 2, 7, "leader"));
    });
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 5));

    // Uncertain members only: S2 left P12, so S1 is fenced at its own attempt while P34 serves on.
    let rig = Rig::seeded(|dir, boxes| {
        std::fs::write(dir.join("switch.n"), "7\n").unwrap();
        seed_pairs(boxes);
        boxes.insert("S2".into(), FakeBox::tp1());
    });
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P34", 7));
    assert!(rig.ctl.admits("S3"));
    assert!(!rig.ctl.admits("S1"), "an uncertain leader stays fenced");
    assert_eq!(rig.sent_to(&NAMES), ["S1:abort:5"]);
    rig.tick().await;
    assert!(rig.ctl.admits("S1"), "reopened as verified TP1");
    assert_eq!(rig.sent_to(&["S3", "S4"]), Vec::<String>::new());
}

#[tokio::test]
async fn f12_borrow_off_and_breaker_release_only_the_affected_group() {
    // Borrow: S2 is claimed, so P12 goes back to verified TP1 at once while P34 serves.
    let rig = Rig::with_pairs().await;
    rig.host.parked.lock().unwrap().insert("S2".to_string());
    rig.tick().await;
    assert_eq!(rig.formed(), only("P34", 2));
    assert_eq!(rig.sent_to(&["S1", "S2"]), ["S1:tp1:1", "S2:tp1:1"]);
    assert_eq!(rig.sent_to(&["S3", "S4"]), Vec::<String>::new());
    assert_eq!(rig.box_state("S2"), ("tp1".to_string(), "released".to_string(), None));
    assert_eq!(rig.stat("/reserved"), json!([]));
    assert!(rig.ctl.admits("S3"));

    // Off: removing switch.on releases what is left, without waiting for the hold.
    std::fs::remove_file(rig.dir.path().join("switch.on")).unwrap();
    rig.tick().await;
    assert!(rig.formed().is_empty());
    assert_eq!(rig.box_state("S4").1, "released");

    // A busy group is never interrupted: the release waits for its stream to end.
    let rig = Rig::with_pairs().await;
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig.host.parked.lock().unwrap().insert("S2".to_string());
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(1, 2));
    assert!(rig.calls().is_empty());
    assert!(!rig.ctl.admits("S1"), "the draining leader takes no new work");
    assert!(rig.ctl.admits("S3"));
    rig.host.inflight.lock().unwrap().clear();
    rig.tick().await;
    assert_eq!(rig.formed(), only("P34", 2));

    // Breaker: three P12 failures pin the groups on its boxes. P34 keeps serving.
    let rig = Rig::new();
    rig.with_box("S2", |b| {
        b.fail.insert("join");
    });
    rig.settle(3).await;
    assert_eq!(rig.formed(), only("P34", 2));
    for _ in 0..2 {
        rig.advance(61.0);
        rig.tick().await;
    }
    let pin = |name: &str| rig.dir.path().join(name);
    assert!(pin("switch.pinned.P12").exists());
    assert!(pin("switch.pinned.T4").exists(), "T4 needs the boxes that keep failing");
    assert!(!pin("switch.pinned.P34").exists());
    assert!(!pin("switch.pinned").exists());
    assert!(pin("switch.on").exists(), "the operator switch is not the breaker's to remove");
    assert_eq!(rig.blocker("P12"), json!("pinned"));
    assert_eq!(rig.stat("/groups/P34/pinned"), json!(false));
    rig.clear_calls();
    rig.advance(61.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P34", 2));
    assert_eq!(rig.sent_to(&NAMES), Vec::<String>::new(), "a pinned group is not retried");
    assert_eq!(rig.admitted(), ["S1", "S2", "S3"]);

    // Removing the group's pin file lets it form again.
    rig.with_box("S2", |b| {
        b.fail.clear();
    });
    std::fs::remove_file(pin("switch.pinned.P12")).unwrap();
    rig.tick().await;
    assert_eq!(rig.blocker("P12"), Value::Null);
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(5, 2));
    assert_eq!(rig.blocker("T4"), json!("pinned"));
}

#[tokio::test]
async fn f12_cache_moves_only_between_plain_tp1_boxes_beside_a_pair() {
    let (ports, _) = quiesce_listeners().await;
    let rig = Rig::build(group_cfg(), ports, |_, _| {});
    let open = |rig: &Rig| NAMES.iter().copied().filter(|b| rig.ctl.transfer_open(b)).collect::<Vec<_>>();
    assert_eq!(open(&rig), Vec::<&str>::new(), "no box is verified before its first poll");
    rig.host.active.store(3, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.tick().await;
    assert_eq!(open(&rig), NAMES);
    rig.advance(HOLD_S + 1.0);

    let gate = rig.fake.gate("S1", "form");
    let tick = rig.spawn_tick();
    gate.reached().await;
    assert_eq!(open(&rig), ["S3", "S4"], "boxes held for a transition take no transfer");
    gate.open();
    within(tick).await.unwrap();

    assert_eq!(rig.formed(), only("P12", 1));
    assert_eq!(open(&rig), ["S3", "S4"], "the other pair's boxes still trade cache");

    // A box without the mode endpoint still routes as legacy TP1. That is not a verified report.
    let rig = Rig::seeded(|_, boxes| {
        boxes.get_mut("S4").unwrap().poll_status = Some(404);
    });
    rig.tick().await;
    assert!(rig.ctl.admits("S4"), "generation keeps the legacy fallback");
    assert_eq!(open(&rig), ["S1", "S2", "S3"]);

    // Nor is a report the box has stopped refreshing.
    let rig = Rig::new();
    rig.tick().await;
    rig.with_box("S4", |b| b.poll_status = Some(503));
    rig.tick().await;
    assert_eq!(open(&rig), ["S1", "S2", "S3"]);
}

#[tokio::test]
async fn f13_prompt_cap_uses_the_candidate_leader_and_cannot_be_bypassed() {
    let caps = |dir: &Path, tp2: &str, tp4: &str| {
        std::fs::write(dir.join("tp2.max_prompt_tokens"), tp2).unwrap();
        std::fs::write(dir.join("tp4.max_prompt_tokens"), tp4).unwrap();
    };

    // The candidate group's leader, not one global leader.
    let rig = Rig::with_pairs().await;
    caps(rig.dir.path(), "2000\n", "1000\n");
    assert_eq!(rig.ctl.candidate_leader(Some("S4")), "S3");
    assert_eq!(rig.ctl.candidate_leader(Some("S3")), "S3");
    assert_eq!(rig.ctl.candidate_leader(Some("S2")), "S1");
    assert_eq!(rig.ctl.prompt_limit_for(Some("S4")), Ok(Some(2000)));
    // The home's leader is judged on the uncached estimate, every other leader on the full prompt.
    assert_eq!(rig.ctl.barred_leaders(Some("S4"), 6000, 1500, false), ["S1"]);
    assert_eq!(rig.ctl.barred_leaders(Some("S4"), 6000, 2500, false), ["S1", "S3"]);
    assert_eq!(rig.ctl.barred_leaders(None, 1500, 100, false), Vec::<String>::new());
    assert_eq!(rig.ctl.barred_leaders(Some("S2"), 10, 10, true), ["S1", "S3"]);
    assert_eq!(rig.ctl.prompt_reason_for(Some("S4"), 2000), None);
    assert_eq!(rig.ctl.prompt_reason_for(Some("S4"), 2001).as_deref(), Some("prompt_limit:2001>2000"));
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 3));
    assert_eq!(rig.ctl.candidate_leader(Some("S4")), "S1");
    assert_eq!(rig.ctl.prompt_limit_for(Some("S3")), Ok(Some(1000)));

    // A missing or malformed cap disables automatic formation for that width only.
    for bad in [None, Some("lots\n")] {
        let rig = Rig::new();
        let cap = rig.dir.path().join("tp2.max_prompt_tokens");
        match bad {
            Some(text) => std::fs::write(&cap, text).unwrap(),
            None => std::fs::remove_file(&cap).unwrap(),
        }
        rig.settle(3).await;
        assert!(rig.formed().is_empty(), "cap {bad:?}");
        assert!(rig.calls().is_empty());
        assert_eq!(rig.blocker("P12"), json!("cap"));
        assert_eq!(rig.blocker("T4"), Value::Null, "TP4 keeps its own valid cap");
    }

    // A formed group that loses its cap fails closed and takes the release path.
    let rig = Rig::with_pairs().await;
    std::fs::remove_file(rig.dir.path().join("tp2.max_prompt_tokens")).unwrap();
    assert_eq!(rig.ctl.prompt_limit_for(Some("S3")), Err("prompt_cap_missing"));
    assert_eq!(rig.ctl.prompt_limit_for(None), Err("prompt_cap_missing"));
    // Even a fully cached prompt has no cap to pass: it runs as TP1 and no formed leader takes it.
    assert_eq!(rig.ctl.prompt_reason_for(Some("S3"), 0).as_deref(), Some("prompt_cap_missing"));
    assert_eq!(rig.ctl.prompt_reason_for(None, 0).as_deref(), Some("prompt_cap_missing"));
    assert_eq!(rig.ctl.barred_leaders(Some("S3"), 0, 0, false), ["S1", "S3"]);
    rig.tick().await;
    assert!(rig.formed().is_empty());
    assert_eq!(rig.admitted(), NAMES);

    // An oversized cold prompt homed on S3 waits, releases only S3's pair, and keeps it calm.
    let rig = Rig::with_pairs().await;
    let oversized = rig.spawn_wait(Some("S3"), Some("prompt_limit:6000>4096"), None);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!oversized.is_finished());
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1), "the other pair keeps serving");
    assert!(within(oversized).await.unwrap().is_ok());
    assert!(rig.ctl.admits("S3"), "the home serves the prompt as TP1");
    assert_eq!(rig.sent_to(&["S1", "S2"]), Vec::<String>::new());
    assert_eq!(rig.ctl.barred_leaders(Some("S3"), 6000, 6000, false), ["S1"], "a retry cannot reach the pair");
    assert_eq!(rig.ctl.barred_leaders(Some("S3"), 4096, 4096, false), Vec::<String>::new());
    rig.advance(10.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1));
    assert_eq!(rig.blocker("P34"), json!("calm"));
    // Prompt step-down uses prompt_calm_s (15 s) instead of the full 120 s calm_s.
    rig.advance(6.0);
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(1, 3));

    // A home that cannot serve TP1 gives the prompt no safe box, so every group is released.
    let rig = Rig::with_pairs().await;
    rig.host.down.lock().unwrap().insert("S3".to_string());
    let stranded = rig.spawn_wait(Some("S3"), Some("prompt_limit:6000>4096"), None);
    tokio::time::sleep(Duration::from_millis(30)).await;
    rig.tick().await;
    assert!(rig.formed().is_empty());
    assert!(within(stranded).await.unwrap().is_ok());

    // So does a prompt with no home: the router could send it to any leader.
    let rig = Rig::with_pairs().await;
    let homeless = rig.spawn_wait(None, Some("prompt_limit:6000>4096"), None);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!homeless.is_finished());
    rig.tick().await;
    assert!(rig.formed().is_empty());
    assert!(within(homeless).await.unwrap().is_ok());
}

#[tokio::test]
async fn f14_a_bad_box_blocks_only_the_groups_it_belongs_to() {
    type Fault = (&'static str, &'static str, fn(&mut FakeBox));
    let faults: [Fault; 5] = [
        ("low memory", "S3", |b| b.room_mib = 100),
        ("clock skew", "S4", |b| b.skew_ms = 5_000),
        ("auth", "S3", |b| b.poll_status = Some(401)),
        ("unsupported", "S4", |b| b.poll_status = Some(404)),
        ("quarantined", "S4", |b| b.quarantined = true),
    ];
    for (label, bad_box, fault) in faults {
        let rig = Rig::new();
        rig.with_box(bad_box, fault);
        rig.settle(3).await;
        assert_eq!(rig.formed(), only("P12", 1), "{label}");
        assert_eq!(rig.admitted().first(), Some(&"S1"), "{label}");
        let touched: Vec<String> = rig
            .sent_to(&["S3", "S4"])
            .into_iter()
            .filter(|c| !c.contains(":abort:"))
            .collect();
        assert_eq!(touched, Vec::<String>::new(), "{label}");
    }

    // Preflight verdicts are reported per group.
    let rig = Rig::new();
    rig.with_box("S3", |b| b.room_mib = 100);
    rig.settle(3).await;
    let skipped: Vec<Value> = rig
        .host
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|e| e["event"] == "switch_skipped")
        .cloned()
        .collect();
    assert_eq!(skipped.len(), 1);
    assert_eq!((skipped[0]["group"].as_str(), skipped[0]["reason"].as_str()), (Some("P34"), Some("memory")));

    // The pair floor is its own file.
    let rig = Rig::new();
    std::fs::write(rig.dir.path().join("tp2.floor_mib"), "65536\n").unwrap();
    rig.settle(3).await;
    assert!(rig.formed().is_empty());
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1), "tp4.floor_mib still admits T4");
}

#[tokio::test]
async fn f15_failed_cleanup_quarantines_the_member_and_orders_a_restart() {
    // Release cleanup fails: S2 neither releases nor accepts the abort.
    let rig = Rig::with_pairs().await;
    rig.with_box("S2", |b| {
        b.ignores_release = true;
        b.fail.insert("abort");
    });
    rig.settle(5).await;
    assert!(rig.formed().is_empty());
    assert!(rig.host.down.lock().unwrap().contains("S2"));
    assert!(rig.restart_ordered("studio2"));
    assert!(!rig.ctl.admits("S2"), "teardown is never assumed");
    assert_eq!(rig.box_state("S2").1, "formed");
    assert!(rig.ctl.admits("S1") && rig.ctl.admits("S3") && rig.ctl.admits("S4"));
    assert!(!rig.restart_ordered("studio1"));

    // Abort cleanup fails: the leader keeps its link after the group falls.
    let rig = Rig::with_pairs().await;
    rig.with_box("S1", |b| {
        b.fail.insert("abort");
    });
    assert!(rig.ctl.fall_group_owned("P12", 1, "fault").await);
    rig.tick().await;
    assert!(!rig.ctl.admits("S1"));
    assert!(rig.ctl.admits("S2"));
    assert!(!rig.restart_ordered("studio1"));
    rig.advance(3.0);
    rig.tick().await;
    assert!(rig.restart_ordered("studio1"));
    assert!(!rig.ctl.admits("S1"));
    assert_eq!(rig.formed(), only("P34", 2));
}

#[tokio::test]
async fn f16_cancelled_timed_out_and_dropped_holds_release_exactly_once() {
    // A short hold that still contains one drain, one formation and its rollback on this rig.
    let mut cfg = group_cfg();
    cfg.hold_max_s = 1.8;
    let rig = Rig::build(cfg, [1; 4], |_, _| {});
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    let gate = rig.fake.gate("S1", "form");
    let tick = rig.spawn_tick();
    gate.reached().await;
    assert_eq!(rig.stat("/reserved"), json!(NAMES));

    // Disconnect during the hold.
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
    let gone = rig.spawn_wait(Some("S2"), None, Some(cancel_rx));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(rig.stat("/member_waiters"), json!(1));
    cancel_tx.send(()).unwrap();
    assert_eq!(within(gone).await.unwrap(), Err("client_gone".to_string()));
    assert_eq!(rig.stat("/member_waiters"), json!(0));

    // Timeout during the hold: the request stops waiting after hold_max_s.
    let timed_out = within(rig.spawn_wait(None, None, None)).await.unwrap();
    assert!(timed_out.as_ref().is_ok_and(|ms| (1750..3000).contains(ms)), "{timed_out:?}");
    assert_eq!(rig.stat("/member_waiters"), json!(0));

    // The form reaches S1 long after its deadline: the box refuses it and the attempt rolls back.
    gate.open();
    within(tick).await.unwrap();
    assert!(rig.formed().is_empty());
    assert_eq!(rig.stat("/reserved"), json!([]));

    // Normal completion wakes the waiter and clears the reservation (0 active + 1 waiter = 1 -> stays T4).
    rig.host.active.store(0, Ordering::Relaxed);
    rig.advance(61.0);
    let gate = rig.fake.gate("S1", "form");
    let tick = rig.spawn_tick();
    gate.reached().await;
    let waiter = rig.spawn_wait(Some("S3"), None, None);
    tokio::time::sleep(Duration::from_millis(30)).await;
    gate.open();
    within(tick).await.unwrap();
    assert!(within(waiter).await.unwrap().is_ok());
    assert_eq!(rig.formed(), only("T4", 2));
    assert_eq!(rig.stat("/reserved"), json!([]));
    assert_eq!(rig.stat("/member_waiters"), json!(0));

    // A transition whose task is dropped mid-flight leaves no reservation behind.
    let rig = Rig::new();
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    let gate = rig.fake.gate("S1", "form");
    let tick = rig.spawn_tick();
    gate.reached().await;
    assert_eq!(rig.stat("/reserved"), json!(["S1", "S2"]));
    tick.abort();
    assert!(tick.await.unwrap_err().is_cancelled());
    assert_eq!(rig.stat("/reserved"), json!([]));
    assert!(rig.formed().is_empty());
    assert!(!rig.ctl.admits("S1"), "S1 answered form and is not verified TP1");
    assert!(rig.ctl.admits("S3"));
}

#[tokio::test]
async fn f17_width_changes_discard_follower_credit_and_keep_the_leader() {
    let rig = Rig::new();
    let dropped = |rig: &Rig| {
        let mut names = std::mem::take(&mut *rig.host.credits_dropped.lock().unwrap());
        names.sort();
        names.dedup();
        names
    };

    // TP1 -> pairs: followers lose credit, each pair leader keeps its committed sessions.
    rig.settle(3).await;
    assert_eq!(dropped(&rig), ["S2", "S4"]);

    // Pairs -> TP1 -> T4: S3 led P34, so its credit is stale once it follows S1.
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 3));
    assert_eq!(dropped(&rig), ["S2", "S3", "S4"]);

    // A clean release keeps the leader's credit; a fall keeps nobody's.
    rig.settle(5).await;
    assert_eq!(dropped(&rig), ["S2", "S3", "S4"]);
    rig.settle(3).await;
    dropped(&rig);
    assert!(rig.ctl.fall_group_owned("P34", 5, "fault").await);
    assert_eq!(dropped(&rig), ["S3", "S4"]);
}

#[tokio::test]
async fn barred_leaders_enforces_cap_in_two_state_tp4_mode() {
    let mut cfg = group_cfg();
    cfg.groups = None;
    let rig = Rig::build(cfg, [1; 4], |dir, _| {
        std::fs::write(dir.join("tp4.max_prompt_tokens"), "2000\n").unwrap();
    });
    assert!(!rig.ctl.grouped());

    // In TP1 mode, nothing is barred even when over the TP4 cap.
    assert_eq!(rig.ctl.barred_leaders(Some("S1"), 6000, 6000, false), Vec::<String>::new());

    // While legacy TP4 is serving, leader S1 is barred whenever the cold estimate exceeds cap,
    // including after cached credit is invalidated before the pick.
    {
        let mut inner = rig.ctl.inner.lock().unwrap();
        inner.layout = Layout::Tp4 { n: 1, drain: DrainState::Ready };
    }
    assert_eq!(rig.ctl.barred_leaders(Some("S1"), 6000, 1500, false), Vec::<String>::new());
    assert_eq!(rig.ctl.barred_leaders(Some("S1"), 6000, 6000, false), ["S1"]);
    assert_eq!(rig.ctl.barred_leaders(None, 6000, 100, false), ["S1"]);
    assert_eq!(rig.ctl.barred_leaders(Some("S1"), 100, 100, true), ["S1"]);
}

#[tokio::test]
async fn large_finite_hold_max_s_does_not_disable_formations() {
    let mut cfg = group_cfg();
    cfg.hold_max_s = 1e20;
    cfg.recover_hold_s = 0.0;
    let rig = Rig::build(cfg, [1; 4], |_, _| {});
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));
}

#[tokio::test]
async fn timed_out_poll_never_certifies_stale_formed_report() {
    let rig = Rig::new();
    rig.ctl.poll_all().await;
    let p12 = rig
        .ctl
        .groups
        .iter()
        .find(|g| g.name == "P12")
        .unwrap()
        .clone();

    // Seed S1 as formed on attempt 1 (stale prior poll ok) and S2 as formed too, then hold S1's
    // next /mode poll past the deadline so poll_targets_before times out with S1 unverified.
    {
        let mut boxes = rig.fake.boxes.lock().unwrap();
        boxes.insert("S1".to_string(), FakeBox::formed("P12", 2, 1, "leader"));
        boxes.insert("S2".to_string(), FakeBox::formed("P12", 2, 1, "follower"));
    }
    rig.ctl.poll_all().await;
    assert!(rig.ctl.inner.lock().unwrap().polled("S1"));

    let gate = rig.fake.gate("S1", "mode");
    let deadline = Instant::now() + Duration::from_millis(60);
    let polled_all = rig.ctl.poll_targets_before(Some(&p12), Some(deadline)).await;
    assert!(!polled_all, "cancelled poll must report incomplete");
    assert!(
        !rig.ctl.inner.lock().unwrap().polled("S1"),
        "timed-out member must not keep a stale last_poll_ok=true"
    );
    assert!(
        rig.ctl.inner.lock().unwrap().polled("S2"),
        "member that completed before timeout keeps its fresh poll"
    );
    gate.open();
}

#[tokio::test]
async fn grouped_startup_holds_until_prime_adopt_places_tp2_pair() {
    let rig = Rig::seeded(|_, boxes| {
        boxes.insert("S1".to_string(), FakeBox::formed("P12", 2, 7, "leader"));
        boxes.insert("S2".to_string(), FakeBox::formed("P12", 2, 7, "follower"));
    });

    assert!(!rig.ctl.is_adopted());
    assert!(!rig.ctl.admits("S1"));
    assert!(
        rig.ctl.member_wait_budget(None, false).is_some(),
        "grouped startup must hold requests until initial layout adoption runs"
    );

    let ctl = Arc::clone(&rig.ctl);
    let waiter = tokio::spawn(async move { ctl.wait_admission_for(None, None, None).await });
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(!waiter.is_finished(), "grouped waiter must hold before adoption");

    rig.ctl.prime_adopt(Duration::from_secs(2)).await;
    assert!(rig.ctl.is_adopted());
    assert_eq!(rig.formed(), only("P12", 7));
    assert!(rig.ctl.admits("S1"));
    assert!(rig.ctl.admits("S3"));
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("grouped waiter must wake once prime_adopt finishes")
        .unwrap()
        .expect("grouped wait_admission_for must succeed");
}

#[tokio::test]
async fn grouped_startup_waiter_recomputes_prompt_cap_after_tp4_adoption() {
    let rig = Rig::seeded(|dir, boxes| {
        std::fs::remove_file(dir.join("tp4.max_prompt_tokens")).unwrap();
        boxes.insert("S1".to_string(), FakeBox::formed("T4", 4, 9, "leader"));
        boxes.insert("S2".to_string(), FakeBox::formed("T4", 4, 9, "follower"));
        boxes.insert("S3".to_string(), FakeBox::formed("T4", 4, 9, "follower"));
        boxes.insert("S4".to_string(), FakeBox::formed("T4", 4, 9, "follower"));
    });

    // Before adoption no group is formed, so prompt_reason_for uses the TP2 cap and returns None.
    assert!(!rig.ctl.is_adopted());
    assert_eq!(rig.ctl.prompt_reason_for(None, 100), None);

    let ctl = Arc::clone(&rig.ctl);
    let waiter = tokio::spawn(async move {
        ctl.wait_admission_for_uncached(None, 100, None, None).await
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(!waiter.is_finished(), "waiter must hold before adoption");

    // Adopting T4 exposes the missing TP4 prompt cap; waiter must stay held until T4 releases.
    rig.ctl.prime_adopt(Duration::from_secs(2)).await;
    assert!(rig.ctl.is_adopted());
    assert_eq!(rig.formed(), only("T4", 9));
    assert_eq!(
        rig.ctl.prompt_reason_for(None, 100).as_deref(),
        Some("prompt_cap_missing")
    );
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        !waiter.is_finished(),
        "waiter must not wake into barred TP4 before release to TP1"
    );

    rig.tick().await;
    assert!(rig.formed().is_empty(), "TP4 without cap must release to TP1");
    assert_eq!(rig.admitted(), NAMES);
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("waiter must wake once TP4 releases to TP1")
        .unwrap()
        .expect("wait_admission_for_uncached must succeed");
}

#[tokio::test]
async fn grouped_manual_mode_reallocates_tp1_tp2_tp4_immediately_and_respects_safety() {
    let mut cfg = group_cfg();
    cfg.hold_s = 60.0; // Large hold_s proves manual switches bypass demand hold immediately.
    let rig = Rig::build(cfg, [1; 4], |_, _| {});

    assert_eq!(rig.ctl.supported_modes(), vec!["auto", "tp1", "tp2", "tp4"]);
    assert!(rig.ctl.set_manual_mode("tp8").is_err());

    // Adopt and settle into T4 under auto (1 active session).
    rig.host.active.store(1, Ordering::SeqCst);
    rig.tick().await;
    rig.advance(61.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 1));
    assert_eq!(rig.ctl.layout_mode_n().0, "tp4");
    assert_eq!(rig.ctl.stats()["manual_mode"], json!("auto"));
    assert_eq!(rig.ctl.stats()["available_modes"], json!(["auto", "tp1", "tp2", "tp4"]));

    // Pin TP2x2: releases T4 and forms P12 + P34 immediately without advancing clock by hold_s.
    rig.ctl.set_manual_mode("tp2").expect("pin tp2");
    rig.tick().await;
    assert_eq!(rig.ctl.layout_mode_n().0, "tp2");
    assert_eq!(rig.formed().into_iter().map(|(k, _)| k).collect::<Vec<_>>(), vec!["P12", "P34"]);
    assert_eq!(rig.ctl.stats()["manual_mode"], json!("tp2"));

    // Pin TP1: releases both pairs immediately -> 4x TP1.
    rig.ctl.set_manual_mode("tp1").expect("pin tp1");
    rig.tick().await;
    assert_eq!(rig.ctl.layout_mode_n().0, "tp1");
    assert!(rig.formed().is_empty());

    // Even with 5 concurrent generations (auto would want TP1), pinning TP4 forms T4 immediately.
    rig.host.active.store(5, Ordering::SeqCst);
    rig.ctl.set_manual_mode("tp4").expect("pin tp4");
    rig.tick().await;
    assert_eq!(rig.ctl.layout_mode_n().0, "tp4");
    assert_eq!(rig.formed().into_iter().map(|(k, _)| k).collect::<Vec<_>>(), vec!["T4"]);

    // Returning to Auto immediately yields back to demand (5 concurrent -> TP1).
    rig.ctl.set_manual_mode("auto").expect("return to auto");
    rig.tick().await;
    assert_eq!(rig.ctl.layout_mode_n().0, "tp1");
    assert!(rig.formed().is_empty());
    assert_eq!(rig.ctl.stats()["manual_mode"], json!("auto"));

    // Safety check: pinning TP4 still yields when switch.on is removed.
    rig.ctl.set_manual_mode("tp4").expect("pin tp4 again");
    rig.tick().await;
    assert_eq!(rig.ctl.layout_mode_n().0, "tp4");
    std::fs::remove_file(rig.dir.path().join("switch.on")).unwrap();
    rig.tick().await;
    assert_eq!(rig.ctl.layout_mode_n().0, "tp1");
    assert!(rig.formed().is_empty());
}

#[tokio::test]
async fn grouped_noop_auto_respects_hold_and_pin_skips_stay_tp1_calm() {
    let mut cfg = group_cfg();
    cfg.hold_s = 60.0;
    cfg.calm_s = 120.0;
    let rig = Rig::build(cfg, [1; 4], |_, _| {});

    // Settle into T4 under auto.
    rig.host.active.store(1, Ordering::SeqCst);
    rig.tick().await;
    rig.advance(61.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 1));

    // Concurrency spikes to 5, then no-op set_manual_mode("auto") must NOT cut hold_s short.
    rig.host.active.store(5, Ordering::SeqCst);
    rig.ctl.set_manual_mode("auto").expect("noop auto");
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 1), "noop auto must not release T4 inside hold_s");

    // Pin TP4: stay_tp1() must not arm calm_until while an operator pin is active.
    rig.ctl.set_manual_mode("tp4").expect("pin tp4");
    rig.ctl.stay_tp1();
    assert_eq!(rig.ctl.stats()["calm_until"], Value::Null);
}

#[tokio::test]
async fn atomic_tp4_to_tp2_handoff_keeps_reservations_across_release_and_form() {
    let rig = Rig::new();
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));

    // Pin TP2 while S1 has an active stream; waiter homed on S1 queues behind T4 drain.
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig.ctl.set_manual_mode("tp2").expect("pin tp2");
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 1));

    let waiter = rig.spawn_wait(Some("S1"), None, None);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while rig.stat("/member_waiters") != json!(1) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Gate P12's form so we can inspect reservations mid-handoff between T4 release and P12/P34 form.
    rig.host.inflight.lock().unwrap().clear();
    let gate = rig.fake.gate("S1", "form");
    let tick = rig.spawn_tick();
    gate.reached().await;
    assert!(rig.formed().is_empty(), "T4 already released");
    assert_eq!(
        rig.stat("/reserved"),
        json!(NAMES),
        "S3/S4 must remain reserved during P12 formation so waiters cannot leak onto TP1 S3/S4"
    );
    assert!(!rig.ctl.admits("S3") && !rig.ctl.admits("S4"));
    assert_eq!(rig.stat("/member_waiters"), json!(1), "S1 waiter stays held until P12 commits");

    gate.open();
    within(tick).await.unwrap();
    assert!(within(waiter).await.unwrap().is_ok());
    assert_eq!(rig.formed(), pairs(2, 3));
}

#[tokio::test]
async fn auto_does_not_dissolve_formed_tp2_when_wider_tp4_is_busy() {
    let rig = Rig::new();
    // Form P12 while S3 is busy so P34 stays unformed (P12 + TP1x2).
    rig.host.active.store(2, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1));

    // Concurrency drops to 1 (Auto wants T4), while S3 is STILL busy in TP1.
    // Auto must NOT dissolve idle P12 to 4xTP1 while T4 cannot form.
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(
        rig.formed(),
        only("P12", 1),
        "P12 must stay formed when wider target T4 is blocked by busy S3"
    );

    // Once S3 finishes, P12 releases and T4 forms cleanly in one tick.
    rig.host.inflight.lock().unwrap().clear();
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 2));
}

#[tokio::test]
async fn manual_tp2_drains_busy_tp1_pair_and_forms_immediately_on_idle() {
    let rig = Rig::new();
    // Start in 4xTP1 with S3 and S4 busy.
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.host.inflight.lock().unwrap().insert("S4".to_string(), 1);

    rig.ctl.set_manual_mode("tp2").expect("pin tp2");
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1), "idle P12 forms immediately");
    assert!(!rig.ctl.admits("S3") && !rig.ctl.admits("S4"), "busy P34 enters manual form_drain");
    assert_eq!(
        rig.ctl.member_wait_budget(Some("S3"), false),
        Some(rig.ctl.admission.down_drain_wait_s()),
        "new turns for draining S3 wait out the formation drain instead of escaping"
    );

    // As soon as S3 and S4 finish their current turn, P34 forms on the very next tick.
    rig.host.inflight.lock().unwrap().clear();
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(1, 2));
    assert!(rig.ctl.admits("S1") && rig.ctl.admits("S3"));
    let events = rig.host.events.lock().unwrap();
    assert!(events.iter().any(|e| e["event"] == "form_drain" && e["phase"] == "start" && e["group"] == "P34"));
    assert!(events.iter().any(|e| e["event"] == "form_drain" && e["phase"] == "end" && e["outcome"] == "idle"));
    assert!(events.iter().any(|e| e["event"] == "policy_state"));
}

#[tokio::test]
async fn form_drain_times_out_when_plain_members_idle_while_subgroup_stays_formed() {
    let rig = Rig::new();
    // Form P12 while S3 is busy so layout is P12 + plain TP1 (S3, S4).
    rig.host.active.store(2, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1));

    // P12 has a long-running generation; pin TP4 -> T4 starts form_drain on plain S3/S4.
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig.ctl.set_manual_mode("tp4").expect("pin tp4");
    rig.tick().await;
    assert!(!rig.ctl.admits("S3") && !rig.ctl.admits("S4"));

    // S3 finishes while S1 stays busy inside P12. Advance past down_drain_s: form_drain must time out
    // instead of keeping S3/S4 permanently blackholed.
    rig.host.inflight.lock().unwrap().remove("S3");
    rig.tick().await;
    rig.advance(rig.ctl.config.down_drain_s + 1.0);
    rig.tick().await;
    assert!(
        rig.ctl.admits("S3") && rig.ctl.admits("S4"),
        "S3/S4 must reopen after form_drain timeout even while P12 remains formed"
    );
    assert_eq!(rig.stat("/reserved"), json!([]));
}

#[tokio::test]
async fn manual_step_up_holds_released_subgroup_atomically_and_allows_preimport_transfer() {
    let rig = Rig::new();
    // Layout: P12 formed + plain TP1 (S3 busy, S4 idle).
    rig.host.active.store(2, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1));

    // Pin TP4 -> T4 starts form_drain on S3/S4 while P12 stays formed (wider T4 blocked by busy S3).
    rig.ctl.set_manual_mode("tp4").expect("pin tp4");
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1));
    assert!(!rig.ctl.admits("S3") && !rig.ctl.admits("S4"));
    // Verify transfer_open stays strict for non-preimport callers while preimport_open permits settled for_form.
    assert!(
        !rig.ctl.transfer_open("S3") && !rig.ctl.preimport_open("S3"),
        "transfer and preimport must stay closed while S3 is still actively draining"
    );
    let saved_drain = {
        let mut inner = rig.ctl.inner.lock().unwrap();
        let r = inner.reserved.get_mut("S3").expect("S3 reserved");
        let drain = r.clone();
        r.settle();
        drain
    };
    assert!(
        !rig.ctl.transfer_open("S3"),
        "generic transfer_open must remain closed for for_form reservations"
    );
    assert!(
        rig.ctl.preimport_open("S3"),
        "preimport_open must allow preimport on settled for_form reservation"
    );
    {
        let mut inner = rig.ctl.inner.lock().unwrap();
        inner.reserved.insert("S3".to_string(), saved_drain);
    }

    // Gate T4 form right after S3 finishes: P12 releases with keep_held and T4 takes all 4
    // reservations atomically without opening S1/S2 admission.
    rig.host.inflight.lock().unwrap().clear();
    let gate = rig.fake.gate("S1", "form");
    let tick = rig.spawn_tick();
    gate.reached().await;
    assert!(rig.formed().is_empty(), "P12 released ahead of T4 form");
    assert_eq!(
        rig.stat("/reserved"),
        json!(NAMES),
        "all 4 boxes stay reserved across P12 -> T4 step-up handoff"
    );

    gate.open();
    within(tick).await.unwrap();
    assert_eq!(rig.formed(), only("T4", 2));
}

#[tokio::test]
async fn form_drain_cancel_keeps_demand_step_down_and_timeout_does_not_block_forced_release() {
    let rig = Rig::new();
    // 1. P12 formed, S3 busy -> manual TP2 puts P34 in form_drain.
    rig.host.active.store(2, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.ctl.set_manual_mode("tp2").expect("pin tp2");
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1));
    assert!(!rig.ctl.admits("S3") && !rig.ctl.admits("S4"));

    // Switch back to auto with 5 concurrent generations (target 4xTP1) while P12 is busy:
    // cancelling P34's for_form drain must NOT wipe P12's freshly latched demand_step_down.
    rig.host.active.store(5, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig.ctl.set_manual_mode("auto").expect("switch auto");
    rig.tick().await;
    assert!(
        rig.ctl.inner.lock().unwrap().control.step_down().is_some(),
        "cancelling P34 for_form drain must not wipe demand_step_down"
    );

    // 2. Start fresh on P34 form_drain timeout: verify release_retry_at is untouched so a forced
    // release after P34 subsequently forms is NOT blocked for calm_s.
    rig.host.inflight.lock().unwrap().clear();
    rig.host.active.store(1, Ordering::Relaxed);
    rig.tick().await; // finishes P12 drain -> 4xTP1
    rig.ctl.set_manual_mode("tp2").expect("pin tp2");
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.tick().await; // P12 forms, P34 starts form_drain
    rig.advance(rig.ctl.config.down_drain_s + 1.0);
    rig.tick().await; // P34 form_drain times out (writes form_drain_retry_at, not release_retry_at)
    assert!(
        !rig.ctl.inner.lock().unwrap().release_retry_at.contains_key("P34"),
        "form_drain timeout must not pollute release_retry_at"
    );
    // S3 finishes -> P34 forms immediately (poll_or_start_form_drain returns NotNeeded when idle).
    rig.host.inflight.lock().unwrap().clear();
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(2, 3));
    // Now S3 becomes busy and a forced borrow arrives within calm_s -> P34 must start down_drain immediately.
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.host.parked.lock().unwrap().insert("S3".to_string());
    rig.tick().await;
    assert!(
        !rig.ctl.admits("S3"),
        "forced release of P34 must not be blocked by earlier form_drain timeout"
    );
}

#[tokio::test]
async fn manual_2xtp2_to_tp4_drains_both_pairs_coordinated_without_leaking_or_livelocking() {
    // Trigger A: both formed TP2 pairs busy -> pinning TP4 must close admission on all 4 boxes
    // while keeping both pairs formed until both finish, then step up atomically to T4.
    let rig = Rig::with_pairs().await;
    assert_eq!(rig.formed(), pairs(1, 2));

    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.ctl.set_manual_mode("tp4").expect("pin tp4");
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(1, 2), "both pairs stay formed while draining");
    assert!(
        !rig.ctl.admits("S1") && !rig.ctl.admits("S3"),
        "both P12 and P34 must close admission during coordinated manual TP4 step-up"
    );
    assert!(
        rig.ctl.member_wait_budget(Some("S1"), false).is_some()
            && rig.ctl.member_wait_budget(Some("S3"), false).is_some(),
        "new requests wait instead of spilling onto an open sibling pair"
    );

    // Trigger B: one pair finishes while the other is still busy -> idle pair stays formed and
    // closed (neither prematurely dissolved to TP1 nor reopened to accept spilled traffic).
    rig.host.inflight.lock().unwrap().remove("S3");
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(1, 2), "idle P34 must not dissolve before busy P12 finishes");
    assert!(!rig.ctl.admits("S1") && !rig.ctl.admits("S3"));

    // Once P12 finishes, both pairs release atomically with keep_held and T4 forms in one tick.
    rig.host.inflight.lock().unwrap().clear();
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 3));
}

#[tokio::test]
async fn manual_tp4_reserves_idle_plain_members_and_restores_handoff_across_stale_retry() {
    // 1. P12 busy + idle plain S3/S4 -> pinning TP4 must close admission on ALL 4 boxes (including
    //    idle S3/S4) so new traffic cannot land on S3/S4 and cancel P12's drain.
    let rig = Rig::new();
    rig.host.active.store(2, Ordering::Relaxed);
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1));

    rig.host.inflight.lock().unwrap().clear();
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig.ctl.set_manual_mode("tp4").expect("pin tp4");
    rig.tick().await;
    assert_eq!(rig.formed(), only("P12", 1));
    assert!(
        !rig.ctl.admits("S1") && !rig.ctl.admits("S3") && !rig.ctl.admits("S4"),
        "manual TP4 must hold idle plain S3/S4 alongside draining P12"
    );

    // Finish P12 -> T4 forms atomically.
    rig.host.inflight.lock().unwrap().clear();
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 2));

    // 2. Stale retry during T4 -> [P12, P34] handoff must restore the T4 handoff reservation on S1/S2
    //    between attempt #1 (409 stale) and retry #2 without waking S1 waiters early.
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig.ctl.set_manual_mode("tp2").expect("pin tp2");
    rig.tick().await;
    let waiter = rig.spawn_wait(Some("S1"), None, None);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while rig.stat("/member_waiters") != json!(1) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    rig.host.inflight.lock().unwrap().clear();
    // Gate P12's drain on S2, THEN raise S2's high-water mark so P12 attempt #1 hits 409 stale
    // (after T4 has already released cleanly). Then gate attempt #1's post-abort poll and retry #2's
    // preflight ("mode" on S1) strictly AFTER drop(held) and BEFORE retry #2's reserve_for.
    let gate_stale = rig.fake.gate("S2", "drain");
    let tick = rig.spawn_tick();
    gate_stale.reached().await;
    rig.with_box("S2", |b| b.hw = 10);
    let gate_abort_poll = rig.fake.gate("S1", "mode");
    gate_stale.open();
    gate_abort_poll.reached().await;
    let gate_preflight2 = rig.fake.gate("S1", "mode");
    gate_abort_poll.open();
    gate_preflight2.reached().await;
    tokio::task::yield_now().await;
    assert_eq!(
        rig.stat("/reserved"),
        json!(NAMES),
        "S1/S2 must remain reserved between stale attempt #1 drop(held) and retry #2 reserve_for"
    );
    assert_eq!(
        rig.stat("/member_waiters"),
        json!(1),
        "S1 waiter must not escape during stale retry gap"
    );
    assert!(
        !rig.ctl.transfer_open("S3") && !rig.ctl.transfer_open("S4"),
        "generic transfer_open must stay closed on S3/S4 while P12 is forming"
    );
    gate_preflight2.open();
    within(tick).await.unwrap();
    assert!(within(waiter).await.unwrap().is_ok());
    assert_eq!(rig.formed(), pairs(11, 12));

    // 3. Explicit manual mode switch clears both form_drain_retry_at and release_retry_at.
    {
        let mut inner = rig.ctl.inner.lock().unwrap();
        inner.form_drain_retry_at.insert("T4".to_string(), 999_999.0);
        inner.release_retry_at.insert("P12".to_string(), 999_999.0);
    }
    rig.ctl.set_manual_mode("tp4").expect("pin tp4 again");
    assert!(rig.ctl.inner.lock().unwrap().form_drain_retry_at.is_empty());
    assert!(rig.ctl.inner.lock().unwrap().release_retry_at.is_empty());
}

#[tokio::test]
async fn wider_step_up_pre_holds_sibling_before_release_await_and_checks_formed_member_poll() {
    // 1. Idle 2xTP2 -> TP4 must reserve P34 BEFORE awaiting P12's POST /v1/tp1 so no traffic
    //    can land on S3 mid-release.
    let rig = Rig::with_pairs().await;
    assert_eq!(rig.formed(), pairs(1, 2));
    rig.ctl.set_manual_mode("tp4").expect("pin tp4");
    let gate_tp1 = rig.fake.gate("S1", "tp1");
    let tick = rig.spawn_tick();
    gate_tp1.reached().await;
    assert!(
        !rig.ctl.admits("S3") && !rig.ctl.admits("S4"),
        "P34 must already be reserved before awaiting P12 release"
    );
    assert_eq!(rig.stat("/reserved"), json!(NAMES));
    gate_tp1.open();
    within(tick).await.unwrap();
    assert_eq!(rig.formed(), only("T4", 3));

    // 2. Transient poll failure on a formed member (formed_polls = [false], below miss_limit)
    //    must stop Auto from dissolving healthy 2xTP2 into stranded 4xTP1.
    let rig2 = Rig::with_pairs().await;
    rig2.host.active.store(1, Ordering::Relaxed);
    rig2.tick().await;
    rig2.advance(HOLD_S + 1.0);
    rig2.with_box("S2", |b| b.formed_polls = vec![false]);
    rig2.tick().await;
    assert_eq!(
        rig2.formed(),
        pairs(1, 2),
        "2xTP2 must stay formed when S2 has a transient poll failure (T4 would be blocked)"
    );
}

#[tokio::test]
async fn live_rdma_topology_gates_incomplete_tp4_and_updates_device_matrix() {
    use crate::cluster::rdma_topology::RdmaTopologyStore;
    use crate::types::RdmaPortTopology;

    let port = |dev: &str, local: &str, remote: Option<&str>| RdmaPortTopology {
        dev: dev.to_string(),
        local_uuid: local.to_string(),
        remote_uuid: remote.map(str::to_string),
        state: Some(if remote.is_some() { "active" } else { "down" }.to_string()),
        ipv4: None,
    };

    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("switch.on"), "").unwrap();
    std::fs::write(dir.path().join("tp2.max_prompt_tokens"), "4096\n").unwrap();
    std::fs::write(dir.path().join("tp4.max_prompt_tokens"), "4096\n").unwrap();
    let ports = [1u16; 4];
    let boxes: HashMap<String, FakeBox> = NAMES
        .iter()
        .map(|n| (n.to_string(), FakeBox::tp1()))
        .collect();
    let fake = Arc::new(FakeCluster {
        layout_dir: dir.path().to_path_buf(),
        boxes: Mutex::new(boxes),
        calls: Mutex::new(Vec::new()),
        gate: Mutex::new(None),
    });
    let host = Arc::new(GroupHost::default());
    let now = Arc::new(Mutex::new(1000.0f64));
    let clock: Clock = {
        let now_ref = now.clone();
        Arc::new(move || *now_ref.lock().unwrap())
    };
    let topo = Arc::new(RdmaTopologyStore::with_clock_and_ttl(
        Vec::new(),
        clock.clone(),
        60.0,
    ));

    // Wire 5 cables: S1-S2, S1-S3, S1-S4, S2-S4, and TWO cables on S3-S4 (missing S2-S3).
    topo.update_node(
        "studio1",
        vec![
            port("rdma_en2", "U12", Some("U21")),
            port("rdma_en13", "U13", Some("U31")),
            port("rdma_en3", "U14", Some("U41")),
        ],
    );
    topo.update_node(
        "studio2",
        vec![
            port("rdma_en2", "U21", Some("U12")),
            port("rdma_en3", "U24", Some("U42")),
        ],
    );
    topo.update_node(
        "studio3",
        vec![
            port("rdma_en13", "U31", Some("U13")),
            port("rdma_en4", "U34A", Some("U43A")),
            port("rdma_en2", "U34B", Some("U43B")),
        ],
    );
    topo.update_node(
        "studio4",
        vec![
            port("rdma_en13", "U41", Some("U14")),
            port("rdma_en2", "U42", Some("U24")),
            port("rdma_en4", "U43A", Some("U34A")),
            port("rdma_en3", "U43B", Some("U34B")),
        ],
    );

    let ctl = Arc::new(
        SwitchController::new(
            backends_on(ports),
            dir.path(),
            group_cfg(),
            BTreeMap::new(),
            fake.clone(),
            Arc::new(AdmissionQueue::default()),
            host.clone(),
        )
        .with_clock(clock)
        .with_tuning(SwitchTuning {
            drain_s: 0.2,
            down_s: 0.3,
            formation_deadline_ms: 300,
            ..SwitchTuning::default()
        })
        .with_rdma_topology(Arc::clone(&topo)),
    );

    // Concurrency = 1 wants T4, but S2-S3 is missing -> T4 skipped cleanly, P12+P34 form instead.
    host.active.store(1, Ordering::SeqCst);
    within(ctl.tick()).await;
    *now.lock().unwrap() += HOLD_S + 1.0;
    within(ctl.tick()).await;
    let formed = ctl.formed_groups();
    assert_eq!(formed.len(), 2, "expected P12 and P34 when T4 lacks S2-S3 cable: {formed:?}");
    assert_eq!(formed[0].0, "P12");
    assert_eq!(formed[1].0, "P34");

    // P34 form payload must automatically include both discovered wires for S3<->S4.
    let p34_form = fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .find(|c| c.backend == "S3" && c.cmd == "form")
        .cloned()
        .expect("S3 should have formed P34");
    assert_eq!(
        p34_form.payload["ibv_devices"],
        json!([
            [null, ["rdma_en2", "rdma_en4"]],
            [["rdma_en3", "rdma_en4"], null]
        ])
    );

    // Now move the 2nd S3-S4 cable back to S2-S3 (refreshing all 4 agents, as 1 Hz ingest does).
    let update_full_mesh = || {
        topo.update_node(
            "studio1",
            vec![
                port("rdma_en2", "U12", Some("U21")),
                port("rdma_en13", "U13", Some("U31")),
                port("rdma_en3", "U14", Some("U41")),
            ],
        );
        topo.update_node(
            "studio2",
            vec![
                port("rdma_en2", "U21", Some("U12")),
                port("rdma_en3", "U24", Some("U42")),
                port("rdma_en4", "U23", Some("U32")),
            ],
        );
        topo.update_node(
            "studio3",
            vec![
                port("rdma_en13", "U31", Some("U13")),
                port("rdma_en4", "U32", Some("U23")),
                port("rdma_en2", "U34B", Some("U43B")),
            ],
        );
        topo.update_node(
            "studio4",
            vec![
                port("rdma_en13", "U41", Some("U14")),
                port("rdma_en2", "U42", Some("U24")),
                port("rdma_en3", "U43B", Some("U34B")),
            ],
        );
    };

    *now.lock().unwrap() += HOLD_S + 1.0;
    update_full_mesh();
    within(ctl.tick()).await;
    *now.lock().unwrap() += HOLD_S + 1.0;
    update_full_mesh();
    within(ctl.tick()).await;
    let formed2 = ctl.formed_groups();
    assert_eq!(formed2.len(), 1);
    assert_eq!(formed2[0].0, "T4");
}

#[tokio::test]
async fn demand_release_drain_holds_sticky_home_while_borrow_drain_spills() {
    // S1 returns from borrow during an active S3 request on P34 (S2 idle).
    let rig = Rig::new();
    rig.host.parked.lock().unwrap().insert("S1".to_string());
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P34", 1));

    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.host.active.store(1, Ordering::Relaxed);
    rig.host.parked.lock().unwrap().remove("S1");
    rig.tick().await;
    assert_eq!(rig.stat("/desired"), json!(["T4"]));
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;

    assert_eq!(rig.formed(), only("P34", 1), "P34 stays formed while draining");
    assert!(!rig.ctl.admits("S3"), "S3 closes admission during demand ReleaseDrain");
    assert!(
        rig.ctl.is_reserved("S3"),
        "demand ReleaseDrain must hold sticky traffic homed on S3"
    );
    assert_eq!(
        rig.ctl.member_wait_budget(Some("S3"), false),
        Some(rig.ctl.admission.down_drain_wait_s()),
        "sticky S3 traffic earns the down-drain wait budget instead of spilling cold to S2"
    );
    assert_eq!(
        rig.ctl.member_wait_budget(None, false),
        None,
        "new cold traffic can still route to idle S2 while P34 drains"
    );

    let waiter = rig.spawn_wait(Some("S3"), None, None);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while rig.stat("/member_waiters") != json!(1) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.stat("/member_waiters"), json!(1));

    // Mid-drain transition Demand -> Borrow flips holds_home false and wakes the parked waiter.
    rig.host.parked.lock().unwrap().insert("S3".to_string());
    rig.tick().await;
    assert!(!rig.ctl.admits("S3"));
    assert!(
        !rig.ctl.is_reserved("S3"),
        "borrow ReleaseDrain must not hold sticky traffic behind a leased box"
    );
    assert_eq!(
        rig.ctl.member_wait_budget(Some("S3"), false),
        None,
        "borrow ReleaseDrain lets traffic spill immediately to idle S2"
    );
    assert!(within(waiter).await.unwrap().is_ok());

    // Clearing borrow allows a fresh demand drain before testing re-borrow drain cancellation.
    rig.host.parked.lock().unwrap().remove("S3");
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert!(rig.ctl.is_reserved("S3"));
    assert_eq!(
        rig.ctl.member_wait_budget(Some("S3"), false),
        Some(rig.ctl.admission.down_drain_wait_s())
    );

    // Clearing demand drain while S1 is re-borrowed wakes a sticky waiter onto warm S3.
    let waiter2 = rig.spawn_wait(Some("S3"), None, None);
    let deadline2 = tokio::time::Instant::now() + Duration::from_secs(2);
    while rig.stat("/member_waiters") != json!(1) && tokio::time::Instant::now() < deadline2 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    rig.host.parked.lock().unwrap().insert("S1".to_string());
    rig.host.inflight.lock().unwrap().clear();
    rig.host.active.store(0, Ordering::Relaxed);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P34", 1));
    assert!(rig.ctl.admits("S3"));
    assert!(within(waiter2).await.unwrap().is_ok());
}

#[tokio::test]
async fn planned_release_drain_settle_keeps_post_drain_wait_budget() {
    let mut cfg = group_cfg();
    // Stay above the HTTP hold cleanup margin (~1.0s) so P34 forms normally while keeping the test fast.
    cfg.hold_max_s = 2.0;
    cfg.down_drain_s = 10.0;
    let rig = Rig::build(cfg, [1; 4], |_, _| {});
    rig.host.parked.lock().unwrap().insert("S1".to_string());
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P34", 1));

    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.host.active.store(1, Ordering::Relaxed);
    rig.host.parked.lock().unwrap().remove("S1");
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert!(rig.ctl.is_reserved("S3"));

    let waiter = rig.spawn_wait(Some("S3"), None, None);
    tokio::time::sleep(Duration::from_millis(2150)).await;
    assert!(!waiter.is_finished(), "waiter stays held past hold_max_s during drain");

    // Gate S3's tp1 release so ReleaseDrain settles into ReleaseHold while S3 remains reserved.
    let gate = rig.fake.gate("S3", "tp1");
    rig.host.inflight.lock().unwrap().clear();
    rig.host.active.store(0, Ordering::Relaxed);
    let tick = rig.spawn_tick();
    gate.reached().await;

    // Wait longer than MEMBER_WAIT_POLL_S (50ms): without post-drain deadline, waiter exits now.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !waiter.is_finished(),
        "waiter must not collapse to elapsed > hold_max_s right as ReleaseDrain settles"
    );
    gate.open();
    within(tick).await.unwrap();
    let res = within(waiter).await.unwrap();
    assert!(res.is_ok());
    assert!(
        !rig.ctl.is_reserved("S3"),
        "waiter must not exit while S3 is still reserved (formed={:?}, admits_S3={})",
        rig.formed(),
        rig.ctl.admits("S3")
    );
}

#[tokio::test]
async fn manual_release_drain_holds_sticky_home() {
    let rig = Rig::new();
    rig.host.parked.lock().unwrap().insert("S1".to_string());
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), only("P34", 1));

    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.host.active.store(1, Ordering::Relaxed);
    rig.ctl.set_manual_mode("tp1").expect("pin tp1");
    rig.tick().await;

    assert!(!rig.ctl.admits("S3"));
    assert!(
        rig.ctl.is_reserved("S3"),
        "manual ReleaseDrain must hold sticky home traffic"
    );
    assert_eq!(
        rig.ctl.member_wait_budget(Some("S3"), false),
        Some(rig.ctl.admission.down_drain_wait_s())
    );

    // Same pinned drain: Borrow drops holds_home, then ending Borrow re-arms it without restarting.
    rig.host.parked.lock().unwrap().insert("S3".to_string());
    rig.tick().await;
    assert!(!rig.ctl.admits("S3"));
    assert!(!rig.ctl.is_reserved("S3"));
    assert_eq!(rig.ctl.member_wait_budget(Some("S3"), false), None);

    rig.host.parked.lock().unwrap().remove("S3");
    rig.tick().await;
    assert!(!rig.ctl.admits("S3"));
    assert!(
        rig.ctl.is_reserved("S3"),
        "ending Borrow during a pinned manual drain must re-arm sticky hold"
    );
    assert_eq!(
        rig.ctl.member_wait_budget(Some("S3"), false),
        Some(rig.ctl.admission.down_drain_wait_s())
    );

    let drains: Vec<(String, String)> = rig
        .host
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|e| e["event"] == "down_drain")
        .map(|e| {
            (
                e["phase"].as_str().unwrap_or("").to_string(),
                e["reason"].as_str().unwrap_or("").to_string(),
            )
        })
        .collect();
    assert_eq!(drains, vec![("start".to_string(), "manual".to_string())]);
}

#[tokio::test]
async fn t4_to_pairs_split_rebalances_during_form_hold_with_transfer_closed() {
    let rig = Rig::new();
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));
    rig.host.preimports.lock().unwrap().clear();
    rig.host.preimport_open_during.lock().unwrap().clear();
    rig.host.events.lock().unwrap().clear();
    *rig.host.preimport_from_hook.lock().unwrap() = Some(Arc::new(|leader, sources, _budget| {
        if leader == "S3" && sources == ["S1"] {
            json!({"enabled": true, "candidates": 4, "moved": 2, "cold": 2})
        } else {
            json!({"enabled": true, "candidates": 0, "moved": 0, "cold": 0})
        }
    }));

    rig.settle(3).await;
    assert_eq!(rig.formed(), pairs(2, 3));

    let preimports = rig.host.preimports.lock().unwrap().clone();
    assert_eq!(
        preimports,
        vec!["S3<-S1", "S1<-S2", "S3<-S4"],
        "split rebalance must call preimport_from(S3, [S1]) before P12/P34 form"
    );

    let observed = rig.host.preimport_open_during.lock().unwrap().clone();
    let (entry, states) = observed
        .iter()
        .find(|(e, _)| e == "S3<-S1")
        .expect("S3<-S1 preimport_from observation recorded");
    assert_eq!(entry, "S3<-S1");
    for (box_name, pre_open, xfer_open) in states {
        assert!(*pre_open, "{box_name} must have preimport_open == true during FormHold");
        assert!(!*xfer_open, "{box_name} must keep transfer_open == false during FormHold");
    }

    let events = rig.host.events.lock().unwrap().clone();
    let rebal = events
        .iter()
        .find(|e| e["event"] == "split_rebalance")
        .expect("split_rebalance event emitted");
    assert_eq!(rebal["from"], json!("S1"));
    assert_eq!(rebal["to"], json!("S3"));
    assert_eq!(rebal["moved"], json!(2));
    assert!(rebal["elapsed_ms"].as_f64().is_some());
    assert!(rebal["skipped_reason"].is_null());
}

#[tokio::test]
async fn t4_to_pairs_split_forms_even_when_rebalance_errors_or_times_out() {
    // Error case: preimport_from returns error payload -> fail-soft, still forms P12 & P34.
    let rig = Rig::new();
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));
    rig.host.events.lock().unwrap().clear();
    *rig.host.preimport_from_hook.lock().unwrap() = Some(Arc::new(|leader, sources, _| {
        if leader == "S3" && sources == ["S1"] {
            json!({"enabled": true, "error": "boom", "moved": 0})
        } else {
            json!({"enabled": true, "candidates": 0, "moved": 0, "cold": 0})
        }
    }));
    rig.settle(3).await;
    assert_eq!(rig.formed(), pairs(2, 3));
    let err_ev = rig
        .host
        .events
        .lock()
        .unwrap()
        .iter()
        .find(|e| e["event"] == "split_rebalance")
        .cloned()
        .expect("split_rebalance error event");
    assert_eq!(err_ev["skipped_reason"], json!("error"));

    // Timeout case: slow preimport_from is cancelled at its bounded cap and cannot starve formation.
    let rig = Rig::new();
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));
    rig.host.events.lock().unwrap().clear();
    rig.host.preimport_delay_ms.store(2_000, Ordering::Relaxed);
    rig.settle(3).await;
    assert_eq!(rig.formed(), pairs(2, 3));
    let timeout_ev = rig
        .host
        .events
        .lock()
        .unwrap()
        .iter()
        .find(|e| e["event"] == "split_rebalance")
        .cloned()
        .expect("split_rebalance timeout event");
    assert_eq!(timeout_ev["skipped_reason"], json!("timeout"));
    let deferred = rig
        .host
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e["event"] == "switch_deferred");
    assert!(!deferred, "bounded split rebalance must not defer P12/P34 formation");
}

#[tokio::test]
async fn formed_topology_binds_single_snapshot_clears_on_release_fault_and_absent_on_adopt() {
    use crate::cluster::rdma_topology::RdmaTopologyStore;
    use crate::solver::signature::TopologyClass;

    let store = Arc::new(RdmaTopologyStore::new(mesh_links()));
    let rig = Rig::build_with_topology(group_cfg(), [1; 4], Some(Arc::clone(&store)), |_, _| {});
    rig.host.active.store(3, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(rig.formed(), pairs(1, 2));

    let snap_before = rig.ctl.solver_switch_snapshot();
    let p12 = snap_before.groups.iter().find(|g| g.name == "P12").unwrap();
    assert!(p12.formed);
    let ft = p12.formed_topology.as_ref().expect("formed P12 has bound topology");
    assert_eq!(ft.class, TopologyClass::FullMesh);
    assert_eq!(ft.boxes, vec!["studio1", "studio2"]);
    assert_eq!(ft.edge_matrix, vec![vec![0, 1], vec![1, 0]]);
    assert!(snap_before.manual_mode_auto);
    assert!(!snap_before.has_active_lease_or_sidecar);

    let empty_port = |dev: &str, uuid: &str| crate::types::RdmaPortTopology {
        dev: dev.to_string(),
        local_uuid: uuid.to_string(),
        remote_uuid: None,
        state: Some("down".to_string()),
        ipv4: None,
    };
    store.update_node("studio1", vec![empty_port("rdma_12", "U1")]);
    store.update_node("studio2", vec![empty_port("rdma_21", "U2")]);
    assert!(store.links().is_empty());

    let snap_after_unplug = rig.ctl.solver_switch_snapshot();
    let p12_after = snap_after_unplug.groups.iter().find(|g| g.name == "P12").unwrap();
    assert_eq!(p12_after.formed_topology.as_ref(), Some(ft));

    assert!(within(rig.ctl.fall_group_owned("P12", 1, "test_fault")).await);
    let snap_after_fault = rig.ctl.solver_switch_snapshot();
    let p12_fault = snap_after_fault.groups.iter().find(|g| g.name == "P12").unwrap();
    assert!(!p12_fault.formed);
    assert!(p12_fault.formed_topology.is_none());

    rig.ctl.set_manual_mode("tp1").unwrap();
    rig.tick().await;
    let snap_after_rel = rig.ctl.solver_switch_snapshot();
    let p34_rel = snap_after_rel.groups.iter().find(|g| g.name == "P34").unwrap();
    assert!(!p34_rel.formed);
    assert!(p34_rel.formed_topology.is_none());
    assert!(!snap_after_rel.manual_mode_auto);

    // 2. Startup adoption leaves formed_topology == None even when links are configured.
    let adopted = Rig::seeded(|_, boxes| {
        boxes.insert("S1".to_string(), FakeBox::formed("P12", 2, 7, "leader"));
        boxes.insert("S2".to_string(), FakeBox::formed("P12", 2, 7, "follower"));
        boxes.insert("S3".to_string(), FakeBox::formed("P34", 2, 8, "leader"));
        boxes.insert("S4".to_string(), FakeBox::formed("P34", 2, 8, "follower"));
    });
    adopted.tick().await;
    assert_eq!(adopted.formed(), pairs(7, 8));
    let snap_adopted = adopted.ctl.solver_switch_snapshot();
    for gname in ["P12", "P34"] {
        let gs = snap_adopted.groups.iter().find(|g| g.name == gname).unwrap();
        assert!(gs.formed);
        assert!(gs.formed_topology.is_none(), "adopted {gname} must not have authoritative topology");
    }
    let adopt_reasons: Vec<&str> = snap_adopted
        .tenure_history
        .iter()
        .map(|r| r.reason.as_str())
        .collect();
    assert_eq!(adopt_reasons, vec!["adopted", "adopted"]);
}

#[tokio::test]
async fn tenure_history_records_transitions_and_caps_at_64() {
    let rig = Rig::new();
    rig.settle(3).await;
    assert_eq!(rig.formed(), pairs(1, 2));

    // Fault P12, then pin tp1 to release P34.
    assert!(within(rig.ctl.fall_group_owned("P12", 1, "boom")).await);
    rig.ctl.set_manual_mode("tp1").unwrap();
    rig.tick().await;
    assert!(rig.formed().is_empty());

    let snap = rig.ctl.solver_switch_snapshot();
    let reasons: Vec<(&str, &str, bool)> = snap
        .tenure_history
        .iter()
        .map(|r| (r.group.as_str(), r.reason.as_str(), r.end_ts.is_some()))
        .collect();
    assert_eq!(
        reasons,
        vec![
            ("P12", "formed", true),
            ("P34", "formed", true),
            ("P12", "fault:boom", true),
            ("P34", "released", true),
        ]
    );
    assert!(snap.tenure_history[0].formed_topology.is_some());
    assert!(snap.tenure_history[1].formed_topology.is_some());

    // Push past TENURE_HISTORY_CAP (64) and verify FIFO cap.
    rig.ctl.set_manual_mode("auto").unwrap();
    let g = rig.ctl.groups.iter().find(|g| g.name == "P12").unwrap().clone();
    for i in 0..40u64 {
        rig.advance(1.0);
        assert!(rig.ctl.try_commit_group(&g, 100 + i, None, None, None));
        rig.advance(1.0);
        rig.ctl.forget_group(&g, &[], &format!("cycle_{i}"), None);
    }
    let capped = rig.ctl.solver_switch_snapshot();
    assert_eq!(capped.tenure_history.len(), TENURE_HISTORY_CAP);
    assert_eq!(capped.tenure_history.last().unwrap().reason, "cycle_39");
}

struct RealMoverBridge {
    layout_dir: PathBuf,
    host: Arc<GroupHost>,
    ctl: Arc<SwitchController>,
    specs: Vec<BackendSpec>,
    table: Mutex<HashMap<String, String>>,
    sids: Mutex<HashMap<String, String>>,
}

impl crate::cluster::mover::MoverHost for RealMoverBridge {
    fn layout_dir(&self) -> &Path {
        &self.layout_dir
    }
    fn fetch_enabled(&self) -> bool {
        crate::cluster::layout::fetch_on(&self.layout_dir)
    }
    fn backends(&self) -> Vec<crate::cluster::mover::BackendMoverSnapshot> {
        let inf = self.host.inflight.lock().unwrap();
        self.specs
            .iter()
            .map(|spec| crate::cluster::mover::BackendMoverSnapshot {
                spec: spec.clone(),
                down: false,
                drained: false,
                admits: true,
                tp_width: 1,
                inflight: *inf.get(&spec.name).unwrap_or(&0) as usize,
                routed: 0,
                active_sessions: 0,
            })
            .collect()
    }
    fn table_home(&self, key: &str) -> Option<String> {
        self.table.lock().unwrap().get(key).cloned()
    }
    fn export_sid(&self, key: &str) -> Option<String> {
        self.sids.lock().unwrap().get(key).cloned()
    }
    fn session_size(&self, _key: &str) -> Option<u64> {
        Some(1024)
    }
    fn active_session_keys(&self, backend_name: &str, _max_age_s: f64) -> Vec<String> {
        self.table
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, v)| v.as_str() == backend_name)
            .map(|(k, _)| k.clone())
            .collect()
    }
    fn idle_candidates(
        &self,
        _backend_name: &str,
        _max_age_s: f64,
        _exclude: &HashSet<String>,
    ) -> Vec<crate::cluster::mover::IdleCandidate> {
        vec![]
    }
    fn preimport_candidates(
        &self,
        leader_name: &str,
        _max_age_s: f64,
    ) -> (Vec<(String, crate::cluster::mover::IdleCandidate)>, usize) {
        let table = self.table.lock().unwrap();
        let mut items = Vec::new();
        for (k, home) in table.iter() {
            if home != leader_name {
                items.push((
                    home.clone(),
                    crate::cluster::mover::IdleCandidate {
                        key: k.clone(),
                        tokens: Some(1024),
                        last: 100.0,
                    },
                ));
            }
        }
        (items, 0)
    }
    fn acquire_inflight(&self, backend_name: &str) {
        *self
            .host
            .inflight
            .lock()
            .unwrap()
            .entry(backend_name.to_string())
            .or_insert(0) += 1;
    }
    fn release_inflight(&self, backend_name: &str) {
        let mut inf = self.host.inflight.lock().unwrap();
        if let Some(v) = inf.get_mut(backend_name) {
            *v = v.saturating_sub(1);
        }
    }
    fn transfer_open(&self, backend_name: &str) -> bool {
        self.ctl.transfer_open(backend_name)
    }
    fn preimport_open(&self, backend_name: &str) -> bool {
        self.ctl.preimport_open(backend_name)
    }
    fn commit_flip(
        &self,
        key: &str,
        _src: &str,
        dst: &str,
        _sid: &str,
        _credit: Option<crate::types::PromptCredit>,
    ) -> bool {
        self.table
            .lock()
            .unwrap()
            .insert(key.to_string(), dst.to_string());
        true
    }
    fn snapshot_credit(
        &self,
        _key: &str,
        _sid: &str,
        _backend_name: &str,
    ) -> Option<crate::types::PromptCredit> {
        None
    }
    fn auth_headers(&self) -> hyper::HeaderMap {
        hyper::HeaderMap::new()
    }
    fn log_event(&self, event: Value) {
        self.host.events.lock().unwrap().push(event);
    }
}

struct DelayMoveExecutor(Duration);

#[async_trait]
impl crate::cluster::mover::MoveTransferExecutor for DelayMoveExecutor {
    async fn execute_move(
        &self,
        _key: &str,
        _sid: &str,
        _src: &BackendSpec,
        _dst: &BackendSpec,
        _auth_headers: &hyper::HeaderMap,
        _timeout: Duration,
    ) -> crate::types::PeerFetchResult {
        if !self.0.is_zero() {
            tokio::time::sleep(self.0).await;
        }
        crate::types::PeerFetchResult {
            ok: true,
            transport: "rdma".to_string(),
            stage: None,
            outcome: "imported".to_string(),
            message: String::new(),
            bytes: 1024,
            offer_ms: None,
            transfer_ms: None,
            attach_ms: None,
            total_ms: 1.0,
            terminal: false,
            duplicate: false,
            memory_refused: false,
        }
    }
}

async fn run_split_with_real_mover(
    keys: &[&str],
    exec_delay: Duration,
) -> (Rig, Arc<RealMoverBridge>, tokio::sync::watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let rig = Rig::new();
    std::fs::write(rig.dir.path().join("fetch.on"), "").unwrap();
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));
    let bridge = Arc::new(RealMoverBridge {
        layout_dir: rig.dir.path().to_path_buf(),
        host: Arc::clone(&rig.host),
        ctl: Arc::clone(&rig.ctl),
        specs: backends_on([1; 4]),
        table: Mutex::new(HashMap::new()),
        sids: Mutex::new(HashMap::new()),
    });
    for key in keys {
        bridge.table.lock().unwrap().insert((*key).into(), "S1".into());
        bridge.sids.lock().unwrap().insert((*key).into(), (*key).into());
    }
    let mover = Arc::new(crate::cluster::mover::Mover::new(
        crate::types::MoverConfig {
            enabled: true,
            interval_s: 0.05,
            max_concurrent: 1,
        },
        Arc::clone(&bridge) as Arc<dyn crate::cluster::mover::MoverHost>,
        Arc::new(DelayMoveExecutor(exec_delay)),
    ));
    *rig.host.mover.lock().unwrap() = Some(Arc::clone(&mover));
    let (tx_stop, rx_stop) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(Arc::clone(&mover).run(rx_stop));
    (rig, bridge, tx_stop, task)
}

#[tokio::test]
async fn chaos_slow_split_releases_mover_slots_and_forms_pairs() {
    let (rig, _bridge, tx_stop, task) =
        run_split_with_real_mover(&["k1", "k2"], Duration::from_secs(2)).await;

    rig.settle(3).await;
    assert_eq!(
        rig.formed(),
        pairs(2, 3),
        "slow split rebalance must cancel running/queued moves and release slots before form_once"
    );
    for name in NAMES {
        let held = *rig.host.inflight.lock().unwrap().get(name).unwrap_or(&0);
        assert_eq!(held, 0, "leaked Mover slot on {name}");
    }

    let _ = tx_stop.send(true);
    let _ = task.await;
}

#[tokio::test]
async fn split_rebalance_passes_real_fraction_to_mover() {
    let (rig, bridge, tx_stop, task) =
        run_split_with_real_mover(&["k1", "k2", "k3", "k4"], Duration::ZERO).await;

    rig.settle(3).await;
    assert_eq!(rig.formed(), pairs(2, 3));
    let on_s3 = ["k1", "k2", "k3", "k4"]
        .iter()
        .filter(|k| bridge.table.lock().unwrap().get(**k).map(String::as_str) == Some("S3"))
        .count();
    assert_eq!(on_s3, 2, "split rebalance must pass fraction=0.5 (not 1.0) to real Mover");
    for name in NAMES {
        let held = *rig.host.inflight.lock().unwrap().get(name).unwrap_or(&0);
        assert_eq!(held, 0, "leaked Mover slot on {name}");
    }

    let _ = tx_stop.send(true);
    let _ = task.await;
}

#[tokio::test]
async fn chaos_rdma_split_preserves_safety_hold_and_retries_after_unpin() {
    use crate::cluster::peer_fetch::{
        AutoTransport, InflightTracker, PeerFetchCoordinator, RdmaTransport, RelayTransport,
    };
    use crate::types::{RdmaLinkConfig, TransportMode};
    use http_body_util::{BodyExt, Full};
    use hyper::body::Bytes;
    use hyper::server::conn::http1 as server_http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response};
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use tokio::net::TcpListener;

    struct HostInflightTracker(Arc<GroupHost>);
    impl InflightTracker for HostInflightTracker {
        fn acquire(&self, backend_name: &str) {
            *self.0.inflight.lock().unwrap().entry(backend_name.into()).or_insert(0) += 1;
        }
        fn release(&self, backend_name: &str) {
            let mut m = self.0.inflight.lock().unwrap();
            let e = m.entry(backend_name.into()).or_insert(0);
            *e = e.saturating_sub(1);
        }
    }

    async fn spawn_stub<F, Fut>(handler: F) -> (u16, tokio::task::JoinHandle<()>)
    where
        F: Fn(Request<hyper::body::Incoming>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Response<Full<Bytes>>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handler = Arc::new(handler);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let h = Arc::clone(&handler);
                        async move { Ok::<_, Infallible>(h(req).await) }
                    });
                    let _ = server_http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        (port, task)
    }

    let props_ok = || {
        Response::builder()
            .status(200)
            .body(Full::new(Bytes::from_static(
                br#"{"server_version":"b1","cache_transfer":{"enabled":true,"http":true,"rdma":true}}"#,
            )))
            .unwrap()
    };

    let delete_entered = Arc::new(tokio::sync::Notify::new());
    let delete_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release_delete = Arc::new(tokio::sync::Notify::new());

    let del_entered_h = Arc::clone(&delete_entered);
    let del_seen_h = Arc::clone(&delete_seen);
    let rel_del_h = Arc::clone(&release_delete);
    let (s1_port, s1_task) = spawn_stub(move |req| {
        let del_entered = Arc::clone(&del_entered_h);
        let del_seen = Arc::clone(&del_seen_h);
        let rel_del = Arc::clone(&rel_del_h);
        async move {
            let path = req.uri().path().to_string();
            let method = req.method().clone();
            let _ = req.into_body().collect().await;
            if path == "/props" {
                return props_ok();
            }
            if method == hyper::Method::POST && path == "/v1/cache/rdma/offer" {
                let body = json!({
                    "transfer_id": "tx-1",
                    "server_version": "b1",
                    "byte_len": 4096,
                    "import_peak": 5120,
                    "token_count": 128,
                    "rdma_dev": "rdma_en2",
                    "qp_mode": "persistent",
                    "regions": [{"addr": 4096, "rkey": 99, "len": 4096}],
                    "expires_ms": 20000
                });
                return Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                    .unwrap();
            }
            if method == hyper::Method::DELETE && path == "/v1/cache/rdma/offer/tx-1" {
                del_seen.store(true, std::sync::atomic::Ordering::SeqCst);
                del_entered.notify_waiters();
                rel_del.notified().await;
                return Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from_static(br#"{"unpinned":true}"#)))
                    .unwrap();
            }
            Response::builder()
                .status(404)
                .body(Full::new(Bytes::from_static(b"{}")))
                .unwrap()
        }
    })
    .await;

    let (s3_port, s3_task) = spawn_stub(move |req| async move {
        let path = req.uri().path().to_string();
        let _ = req.into_body().collect().await;
        if path == "/props" {
            return props_ok();
        }
        if path == "/v1/cache/rdma/pull" {
            // Delay pull past the split rebalance leg budget so Mover cancels mid-pull.
            tokio::time::sleep(Duration::from_secs(5)).await;
            return Response::builder()
                .status(200)
                .body(Full::new(Bytes::from_static(
                    br#"{"status":"imported","bytes":4096,"rdma_ms":1.0,"attach_ms":0.2}"#,
                )))
                .unwrap();
        }
        Response::builder()
            .status(404)
            .body(Full::new(Bytes::from_static(b"{}")))
            .unwrap()
    })
    .await;

    let rig = Rig::new();
    std::fs::write(rig.dir.path().join("fetch.on"), "").unwrap();
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));

    let specs = backends_on([s1_port, 1, s3_port, 1]);
    let bridge = Arc::new(RealMoverBridge {
        layout_dir: rig.dir.path().to_path_buf(),
        host: Arc::clone(&rig.host),
        ctl: Arc::clone(&rig.ctl),
        specs,
        table: Mutex::new(HashMap::new()),
        sids: Mutex::new(HashMap::new()),
    });
    for key in ["k1", "k2"] {
        bridge.table.lock().unwrap().insert(key.into(), "S1".into());
        bridge.sids.lock().unwrap().insert(key.into(), key.into());
    }
    let links = vec![RdmaLinkConfig {
        a: "studio1".into(),
        a_dev: "rdma_en2".into(),
        a_ip: "10.0.0.1".into(),
        b: "studio3".into(),
        b_dev: "rdma_en2".into(),
        b_ip: "10.0.0.3".into(),
        preferred: true,
    }];
    let auto = Arc::new(AutoTransport::new(
        TransportMode::Rdma,
        RdmaTransport::new(links, None, 5000),
        RelayTransport::new(None, 50_000_000),
    ));
    let coord = Arc::new(
        PeerFetchCoordinator::new(auto, 5.0)
            .with_inflight_tracker(Arc::new(HostInflightTracker(Arc::clone(&rig.host)))),
    );
    let exec = Arc::new(crate::cluster::mover::CoordinatorMoveExecutor::new(coord));
    let mover = Arc::new(crate::cluster::mover::Mover::new(
        crate::types::MoverConfig {
            enabled: true,
            interval_s: 0.05,
            max_concurrent: 1,
        },
        Arc::clone(&bridge) as Arc<dyn crate::cluster::mover::MoverHost>,
        exec,
    ));
    *rig.host.mover.lock().unwrap() = Some(Arc::clone(&mover));
    let (tx_stop, rx_stop) = tokio::sync::watch::channel(false);
    let mover_task = tokio::spawn(Arc::clone(&mover).run(rx_stop));

    // Trigger T4 -> P12 + P34 split while DELETE ?clean=0 stays paused.
    rig.settle(3).await;

    // Wait for the detached DELETE ?clean=0 from OfferPinGuard::drop to arrive (if not already).
    if !delete_seen.load(std::sync::atomic::Ordering::SeqCst) {
        let _ = tokio::time::timeout(Duration::from_secs(2), delete_entered.notified()).await;
    }
    assert!(
        delete_seen.load(std::sync::atomic::Ordering::SeqCst),
        "expected detached DELETE ?clean=0 after canceled pull"
    );
    assert_eq!(
        *rig.host.inflight.lock().unwrap().get("S1").unwrap_or(&0),
        1,
        "S1 safety hold must remain pinned while DELETE ?clean=0 is paused"
    );
    assert!(
        rig.formed().iter().any(|(name, _)| name == "P34"),
        "P34 should form immediately"
    );
    assert!(
        !rig.formed().iter().any(|(name, _)| name == "P12"),
        "P12 must defer while S1 safety hold is pinned"
    );
    let events = rig.host.events.lock().unwrap().clone();
    assert!(
        events.iter().any(|e| {
            e.get("event").and_then(Value::as_str) == Some("switch_deferred")
                && e.get("group").and_then(Value::as_str) == Some("P12")
                && e.get("reason").and_then(Value::as_str) == Some("split_cleanup_pending")
        }),
        "expected switch_deferred split_cleanup_pending event for P12, got {events:?}"
    );

    // Release the paused DELETE so S1 unpins, then retry on the next tick.
    release_delete.notify_waiters();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while *rig.host.inflight.lock().unwrap().get("S1").unwrap_or(&0) > 0
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        *rig.host.inflight.lock().unwrap().get("S1").unwrap_or(&0),
        0,
        "S1 inflight must return to 0 after DELETE ?clean=0 completes"
    );

    rig.tick().await;
    assert_eq!(
        rig.formed(),
        pairs(3, 2),
        "P12 must retry and form once S1 unpins"
    );

    let _ = tx_stop.send(true);
    let _ = mover_task.await;
    s1_task.abort();
    s3_task.abort();
}

#[tokio::test]
async fn cancelled_release_drain_bumps_tenure() {
    let rig = Rig::with_pairs().await;
    assert_eq!(rig.formed(), pairs(1, 2));
    let before = rig
        .ctl
        .solver_switch_snapshot()
        .backend_states["S3"]
        .tenure;

    // Hold S3 busy so pinning tp1 leaves P34 in ReleaseDrain, then cancel by returning to auto.
    rig.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    rig.ctl.set_manual_mode("tp1").unwrap();
    rig.tick().await;
    assert_eq!(rig.formed(), only("P34", 2), "P34 must stay formed while draining");
    let during = rig
        .ctl
        .solver_switch_snapshot()
        .backend_states["S3"]
        .tenure;
    assert!(
        during > before,
        "entering ReleaseDrain must bump S3 tenure ({before} -> {during})"
    );

    rig.ctl.set_manual_mode("auto").unwrap();
    rig.tick().await;
    let after = rig
        .ctl
        .solver_switch_snapshot()
        .backend_states["S3"]
        .tenure;
    assert!(
        after >= during && after > before,
        "cancelling ReleaseDrain must preserve bumped tenure (before={before}, during={during}, after={after})"
    );
}

#[tokio::test]
async fn chaos_quarantine() {
    let rig = Rig::with_pairs().await;
    assert_eq!(rig.formed(), pairs(1, 2));
    rig.with_box("S2", |b| b.quarantined = true);
    rig.tick().await;
    let snap = rig.ctl.solver_switch_snapshot();
    assert!(
        !snap.backend_states["S2"].healthy,
        "quarantined S2 polled through Rig must report healthy=false"
    );
    let p12 = snap.groups.iter().find(|g| g.name == "P12").unwrap();
    assert!(
        !p12.healthy,
        "group P12 containing quarantined S2 must report healthy=false"
    );
}

#[tokio::test]
async fn chaos_rdma_fast_cleanup() {
    use crate::cluster::peer_fetch::{
        AutoTransport, InflightTracker, PeerFetchCoordinator, RdmaTransport, RelayTransport,
    };
    use crate::types::{RdmaLinkConfig, TransportMode};
    use http_body_util::{BodyExt, Full};
    use hyper::body::Bytes;
    use hyper::server::conn::http1 as server_http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response};
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use tokio::net::TcpListener;

    struct HostInflightTracker(Arc<GroupHost>);
    impl InflightTracker for HostInflightTracker {
        fn acquire(&self, backend_name: &str) {
            *self.0.inflight.lock().unwrap().entry(backend_name.into()).or_insert(0) += 1;
        }
        fn release(&self, backend_name: &str) {
            let mut m = self.0.inflight.lock().unwrap();
            let e = m.entry(backend_name.into()).or_insert(0);
            *e = e.saturating_sub(1);
        }
    }

    async fn spawn_stub<F, Fut>(handler: F) -> (u16, tokio::task::JoinHandle<()>)
    where
        F: Fn(Request<hyper::body::Incoming>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Response<Full<Bytes>>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handler = Arc::new(handler);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let h = Arc::clone(&handler);
                        async move { Ok::<_, Infallible>(h(req).await) }
                    });
                    let _ = server_http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        (port, task)
    }

    let props_ok = || {
        Response::builder()
            .status(200)
            .body(Full::new(Bytes::from_static(
                br#"{"server_version":"b1","cache_transfer":{"enabled":true,"http":true,"rdma":true}}"#,
            )))
            .unwrap()
    };

    let (s1_port, s1_task) = spawn_stub(move |req| async move {
        let path = req.uri().path().to_string();
        let method = req.method().clone();
        let _ = req.into_body().collect().await;
        if path == "/props" {
            return props_ok();
        }
        if method == hyper::Method::POST && path == "/v1/cache/rdma/offer" {
            let body = json!({
                "transfer_id": "tx-fast",
                "server_version": "b1",
                "byte_len": 4096,
                "import_peak": 5120,
                "token_count": 128,
                "rdma_dev": "rdma_en2",
                "qp_mode": "persistent",
                "regions": [{"addr": 4096, "rkey": 99, "len": 4096}],
                "expires_ms": 20000
            });
            return Response::builder()
                .status(200)
                .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                .unwrap();
        }
        if method == hyper::Method::DELETE && path == "/v1/cache/rdma/offer/tx-fast" {
            tokio::time::sleep(Duration::from_millis(65)).await;
            return Response::builder()
                .status(200)
                .body(Full::new(Bytes::from_static(br#"{"unpinned":true}"#)))
                .unwrap();
        }
        Response::builder()
            .status(404)
            .body(Full::new(Bytes::from_static(b"{}")))
            .unwrap()
    })
    .await;

    let (s3_port, s3_task) = spawn_stub(move |req| async move {
        let path = req.uri().path().to_string();
        let _ = req.into_body().collect().await;
        if path == "/props" {
            return props_ok();
        }
        if path == "/v1/cache/rdma/pull" {
            tokio::time::sleep(Duration::from_secs(5)).await;
            return Response::builder()
                .status(200)
                .body(Full::new(Bytes::from_static(
                    br#"{"status":"imported","bytes":4096,"rdma_ms":1.0,"attach_ms":0.2}"#,
                )))
                .unwrap();
        }
        Response::builder()
            .status(404)
            .body(Full::new(Bytes::from_static(b"{}")))
            .unwrap()
    })
    .await;

    let rig = Rig::new();
    std::fs::write(rig.dir.path().join("fetch.on"), "").unwrap();
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));

    let specs = backends_on([s1_port, 1, s3_port, 1]);
    let bridge = Arc::new(RealMoverBridge {
        layout_dir: rig.dir.path().to_path_buf(),
        host: Arc::clone(&rig.host),
        ctl: Arc::clone(&rig.ctl),
        specs,
        table: Mutex::new(HashMap::new()),
        sids: Mutex::new(HashMap::new()),
    });
    for key in ["k1", "k2"] {
        bridge.table.lock().unwrap().insert(key.into(), "S1".into());
        bridge.sids.lock().unwrap().insert(key.into(), key.into());
    }
    let links = vec![RdmaLinkConfig {
        a: "studio1".into(),
        a_dev: "rdma_en2".into(),
        a_ip: "10.0.0.1".into(),
        b: "studio3".into(),
        b_dev: "rdma_en2".into(),
        b_ip: "10.0.0.3".into(),
        preferred: true,
    }];
    let auto = Arc::new(AutoTransport::new(
        TransportMode::Rdma,
        RdmaTransport::new(links, None, 5000),
        RelayTransport::new(None, 50_000_000),
    ));
    let coord = Arc::new(
        PeerFetchCoordinator::new(auto, 5.0)
            .with_inflight_tracker(Arc::new(HostInflightTracker(Arc::clone(&rig.host)))),
    );
    let exec = Arc::new(crate::cluster::mover::CoordinatorMoveExecutor::new(coord));
    let mover = Arc::new(crate::cluster::mover::Mover::new(
        crate::types::MoverConfig {
            enabled: true,
            interval_s: 0.05,
            max_concurrent: 1,
        },
        Arc::clone(&bridge) as Arc<dyn crate::cluster::mover::MoverHost>,
        exec,
    ));
    *rig.host.mover.lock().unwrap() = Some(Arc::clone(&mover));
    let (tx_stop, rx_stop) = tokio::sync::watch::channel(false);
    let mover_task = tokio::spawn(Arc::clone(&mover).run(rx_stop));

    // With DELETE delayed 65ms (inside the 250ms cleanup wait), both P12 and P34 must form on the split tick.
    rig.settle(3).await;
    let formed = rig.formed();
    assert!(
        formed.iter().any(|(name, _)| name == "P12")
            && formed.iter().any(|(name, _)| name == "P34"),
        "both P12 and P34 must form within cleanup wait when DELETE finishes in 65ms, got {formed:?}"
    );

    let _ = tx_stop.send(true);
    let _ = mover_task.await;
    s1_task.abort();
    s3_task.abort();
}

fn solver_group_cfg() -> SwitcherConfig {
    let mut cfg = group_cfg();
    cfg.solver.policy = crate::solver::SolverPolicy::Solver;
    cfg
}

fn solver_action(
    rig: &Rig,
    id: u64,
    targets: &[&str],
    base_jobs: usize,
    solver_rev: u64,
) -> crate::solver::policy::SolverAction {
    let snap = rig.ctl.solver_switch_snapshot();
    let base_tenure = snap.layout_rev;
    crate::solver::policy::SolverAction {
        id,
        target_groups: targets.iter().map(|s| s.to_string()).collect(),
        manual_epoch: snap.manual_epoch,
        base_tenure,
        expected_tenure: base_tenure,
        base_jobs,
        solver_rev,
        created_at_s: *rig.now.lock().unwrap(),
        drain_ceiling_s: 120.0,
    }
}

#[tokio::test]
async fn solver_action_executes_t4_to_pairs_and_clears_on_settle() {
    let rig = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("switch_n"), "100\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("T4", 4, 100, "leader"));
        for m in ["S2", "S3", "S4"] {
            boxes.insert(m.into(), FakeBox::formed("T4", 4, 100, "follower"));
        }
    });
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 100));

    // Without an active solver action, policy_groups holds T4 steady (does not run widest_for).
    rig.host.active.store(4, Ordering::SeqCst);
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 100));

    let action = solver_action(&rig, 1, &["P12", "P34"], 4, 1);
    rig.ctl.accept_solver_action(action, 1).unwrap();
    assert!(rig.ctl.has_active_solver_action());

    rig.tick().await;
    assert_eq!(rig.formed(), pairs(101, 102));
    assert!(!rig.ctl.has_active_solver_action());
    assert_eq!(
        rig.ctl.take_solver_release_outcomes(),
        vec![SolverReleaseOutcome::ReleaseOk {
            group: "T4".to_string()
        }]
    );
}

#[tokio::test]
async fn solver_action_drain_timeout_clears_action_and_queues_outcome() {
    let rig = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("switch_n"), "100\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("T4", 4, 100, "leader"));
        for m in ["S2", "S3", "S4"] {
            boxes.insert(m.into(), FakeBox::formed("T4", 4, 100, "follower"));
        }
    });
    rig.tick().await;
    assert_eq!(rig.formed(), only("T4", 100));

    // Keep S1 busy past down_drain_s to force drain_timeout.
    rig.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    let action = solver_action(&rig, 2, &["S1", "S2", "S3", "S4"], 1, 2);
    rig.ctl.accept_solver_action(action, 2).unwrap();

    rig.tick().await;
    assert!(rig.ctl.has_active_solver_action(), "must stay latched while draining");

    *rig.now.lock().unwrap() += 65.0;
    rig.tick().await;
    assert!(!rig.ctl.has_active_solver_action(), "drain_timeout must clear active action");
    let outcomes = rig.ctl.take_solver_release_outcomes();
    assert!(
        matches!(
            outcomes.as_slice(),
            [SolverReleaseOutcome::DrainTimeout { group, .. }]
                if group == "T4"
        ),
        "expected DrainTimeout for T4, got {outcomes:?}"
    );
}

#[tokio::test]
async fn solver_action_rejects_stale_inputs_and_fallback_returns_to_legacy() {
    let rig = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("switch_n"), "100\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("T4", 4, 100, "leader"));
        for m in ["S2", "S3", "S4"] {
            boxes.insert(m.into(), FakeBox::formed("T4", 4, 100, "follower"));
        }
    });
    rig.tick().await;

    let mut bad_tenure = solver_action(&rig, 3, &["P12", "P34"], 1, 3);
    bad_tenure.base_tenure += 1;
    assert_eq!(
        rig.ctl.accept_solver_action(bad_tenure, 3),
        Err(crate::solver::policy::StandDownReason::TenureChanged)
    );

    let bad_rev = solver_action(&rig, 4, &["P12", "P34"], 1, 3);
    assert_eq!(
        rig.ctl.accept_solver_action(bad_rev, 99),
        Err(crate::solver::policy::StandDownReason::SolverRevChanged)
    );

    let ok = solver_action(&rig, 5, &["P12", "P34"], 1, 5);
    rig.ctl.accept_solver_action(ok, 5).unwrap();
    rig.ctl.set_solver_fallback_legacy(true);
    assert!(!rig.ctl.has_active_solver_action());

    // Manual pin preempts and refuses new solver actions.
    rig.ctl.set_solver_fallback_legacy(false);
    rig.ctl.set_manual_mode("tp1").unwrap();
    let preempted = solver_action(&rig, 6, &["T4"], 1, 6);
    assert_eq!(
        rig.ctl.accept_solver_action(preempted, 6),
        Err(crate::solver::policy::StandDownReason::ManualPreempt)
    );
}

#[tokio::test]
async fn solver_mode_releases_pinned_or_dead_formed_group() {
    // Breaker pin file releases formed T4 under policy == "solver".
    let rig_pin = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("switch_n"), "100\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("T4", 4, 100, "leader"));
        for m in ["S2", "S3", "S4"] {
            boxes.insert(m.into(), FakeBox::formed("T4", 4, 100, "follower"));
        }
    });
    rig_pin.tick().await;
    assert_eq!(rig_pin.formed(), only("T4", 100));
    std::fs::write(rig_pin.dir.path().join("switch.pinned.T4"), "breaker\n").unwrap();
    rig_pin.tick().await;
    rig_pin.advance(HOLD_S + 1.0);
    rig_pin.tick().await;
    assert!(
        !rig_pin.formed().iter().any(|(name, _)| name == "T4"),
        "pinned T4 must be released under solver policy, got {:?}",
        rig_pin.formed()
    );

    // Dead member releases formed T4 under policy == "solver".
    let rig_down = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("switch_n"), "100\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("T4", 4, 100, "leader"));
        for m in ["S2", "S3", "S4"] {
            boxes.insert(m.into(), FakeBox::formed("T4", 4, 100, "follower"));
        }
    });
    rig_down.tick().await;
    assert_eq!(rig_down.formed(), only("T4", 100));
    rig_down.host.down.lock().unwrap().insert("S2".to_string());
    rig_down.tick().await;
    rig_down.advance(HOLD_S + 1.0);
    rig_down.tick().await;
    assert!(
        !rig_down.formed().iter().any(|(name, _)| name == "T4"),
        "T4 with dead S2 must be released under solver policy, got {:?}",
        rig_down.formed()
    );
}

#[tokio::test]
async fn solver_action_invariants_tenure_cancel_timeout_and_legacy_gate() {
    // Sibling fault before acceptance must never be masked by surviving leader's tenure.
    let rig_c1 = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("switch_n"), "7\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("P12", 2, 5, "leader"));
        boxes.insert("S2".into(), FakeBox::formed("P12", 2, 5, "follower"));
        boxes.insert("S3".into(), FakeBox::formed("P34", 2, 7, "leader"));
        boxes.insert("S4".into(), FakeBox::formed("P34", 2, 7, "follower"));
    });
    rig_c1.tick().await;
    assert_eq!(rig_c1.formed(), pairs(5, 7));
    let stale_action = solver_action(&rig_c1, 10, &["S1", "S2", "S3", "S4"], 2, 10);
    assert!(rig_c1.ctl.fall_group_owned("P12", 5, "fault").await);
    assert_eq!(
        rig_c1.ctl.accept_solver_action(stale_action, 10),
        Err(crate::solver::policy::StandDownReason::TenureChanged)
    );
    rig_c1.tick().await;
    assert_eq!(rig_c1.formed(), only("P34", 7));

    // DrainTimeout on first pair must cancel remaining planned pair releases in same tick.
    let rig_c2 = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("switch_n"), "100\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("P12", 2, 100, "leader"));
        boxes.insert("S2".into(), FakeBox::formed("P12", 2, 100, "follower"));
        boxes.insert("S3".into(), FakeBox::formed("P34", 2, 100, "leader"));
        boxes.insert("S4".into(), FakeBox::formed("P34", 2, 100, "follower"));
    });
    rig_c2.tick().await;
    rig_c2.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    rig_c2.host.inflight.lock().unwrap().insert("S3".to_string(), 1);
    let act_c2 = solver_action(&rig_c2, 11, &["S1", "S2", "S3", "S4"], 2, 11);
    rig_c2.ctl.accept_solver_action(act_c2, 11).unwrap();
    rig_c2.tick().await;
    assert_eq!(rig_c2.formed(), pairs(100, 100));
    rig_c2.host.inflight.lock().unwrap().remove("S3");
    rig_c2.advance(61.0);
    rig_c2.tick().await;
    assert_eq!(rig_c2.formed(), pairs(100, 100), "P34 must not release after P12 times out");
    assert!(!rig_c2.ctl.has_active_solver_action());
    assert_eq!(rig_c2.ctl.take_solver_release_outcomes().len(), 1);

    // hold_s=0 ceiling race must still emit DrainTimeout once down_drain_s expires.
    let mut cfg_c3 = solver_group_cfg();
    cfg_c3.hold_s = 0.0;
    let rig_c3 = Rig::build(cfg_c3, [1; 4], |dir, boxes| {
        std::fs::write(dir.join("switch_n"), "100\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("T4", 4, 100, "leader"));
        for m in ["S2", "S3", "S4"] {
            boxes.insert(m.into(), FakeBox::formed("T4", 4, 100, "follower"));
        }
    });
    rig_c3.tick().await;
    rig_c3.host.inflight.lock().unwrap().insert("S1".to_string(), 1);
    let mut act_c3 = solver_action(&rig_c3, 12, &["S1", "S2", "S3", "S4"], 1, 12);
    act_c3.drain_ceiling_s = 60.0;
    rig_c3.ctl.accept_solver_action(act_c3, 12).unwrap();
    rig_c3.tick().await;
    rig_c3.advance(60.1);
    rig_c3.tick().await;
    let outcomes_c3 = rig_c3.ctl.take_solver_release_outcomes();
    assert!(
        matches!(
            outcomes_c3.as_slice(),
            [SolverReleaseOutcome::DrainTimeout { group, .. }]
                if group == "T4"
        ),
        "expected DrainTimeout even when hold_s=0 hits drain ceiling first, got {outcomes_c3:?}"
    );

    // Legacy mode must never accumulate solver_release_outcomes.
    let rig_c7 = Rig::with_pairs().await;
    rig_c7.ctl.set_manual_mode("tp1").unwrap();
    rig_c7.tick().await;
    assert_eq!(rig_c7.formed(), vec![]);
    assert!(rig_c7.ctl.take_solver_release_outcomes().is_empty());

    // Refused release on first pair clears action and prevents tearing down surviving pair.
    let rig_refuse = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("switch_n"), "100\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("P12", 2, 100, "leader"));
        boxes.insert("S2".into(), FakeBox::formed("P12", 2, 100, "follower"));
        boxes.insert("S3".into(), FakeBox::formed("P34", 2, 100, "leader"));
        boxes.insert("S4".into(), FakeBox::formed("P34", 2, 100, "follower"));
    });
    rig_refuse.tick().await;
    rig_refuse.with_box("S1", |b| {
        b.fail.insert("tp1");
    });
    let act_refuse = solver_action(&rig_refuse, 13, &["S1", "S2", "S3", "S4"], 2, 13);
    rig_refuse.ctl.accept_solver_action(act_refuse, 13).unwrap();
    rig_refuse.tick().await;
    assert_eq!(
        rig_refuse.formed(),
        only("P34", 100),
        "P34 must remain formed when P12 tp1 release is refused"
    );
    assert!(!rig_refuse.ctl.has_active_solver_action());
}

#[tokio::test]
async fn fit_to_form_refuses_mismatched_build_id_and_allows_absent() {
    let rig = Rig::build(solver_group_cfg(), [1; 4], |_, boxes| {
        boxes.insert("S1".into(), FakeBox::tp1());
        boxes.insert("S2".into(), FakeBox::tp1());
        boxes.insert("S3".into(), FakeBox::tp1());
        boxes.insert("S4".into(), FakeBox::tp1());
    });
    rig.tick().await;

    {
        let mut inner = rig.ctl.lock();
        let g = rig.ctl.groups.iter().find(|g| g.name == "P12").unwrap();
        inner.polls.get_mut("S1").unwrap().report.as_mut().unwrap().build_id =
            Some("build-alpha".to_string());
        inner.polls.get_mut("S2").unwrap().report.as_mut().unwrap().build_id =
            Some("build-beta".to_string());
        let err = rig
            .ctl
            .fit_to_form(&inner, Some(g), false)
            .expect_err("mismatched build_id must fail");
        assert_eq!(err.0, "mixed_build");

        // One-sided absent build_id must also refuse formation.
        inner.polls.get_mut("S2").unwrap().report.as_mut().unwrap().build_id = None;
        let err = rig
            .ctl
            .fit_to_form(&inner, Some(g), false)
            .expect_err("one-sided absent build_id must fail");
        assert_eq!(err.0, "mixed_build");
    }

    // accept_solver_action rejects unfit mixed-build target before setting active_solver_action.
    let bad_act = solver_action(&rig, 1, &["P12", "P34"], 2, 1);
    assert_eq!(
        rig.ctl.accept_solver_action(bad_act, 1),
        Err(StandDownReason::TargetUnfit)
    );
    assert!(!rig.ctl.has_active_solver_action());

    // Intact P12 with mixed P34 (S3 absent, S4 present) must fail accept_solver_action.
    {
        let mut inner = rig.ctl.lock();
        inner.polls.get_mut("S1").unwrap().report.as_mut().unwrap().build_id =
            Some("build-alpha".to_string());
        inner.polls.get_mut("S2").unwrap().report.as_mut().unwrap().build_id =
            Some("build-alpha".to_string());
        inner.polls.get_mut("S3").unwrap().report.as_mut().unwrap().build_id = None;
        inner.polls.get_mut("S4").unwrap().report.as_mut().unwrap().build_id =
            Some("build-alpha".to_string());
    }
    let bad_p34 = solver_action(&rig, 2, &["P12", "P34"], 2, 2);
    assert_eq!(
        rig.ctl.accept_solver_action(bad_p34, 2),
        Err(StandDownReason::TargetUnfit)
    );
    assert!(!rig.ctl.has_active_solver_action());

    // Retained pinned P12 must fail accept_solver_action even when already formed.
    let rig_pin = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("switch_n"), "100\n").unwrap();
        boxes.insert("S1".into(), FakeBox::formed("P12", 2, 100, "leader"));
        boxes.insert("S2".into(), FakeBox::formed("P12", 2, 100, "follower"));
        boxes.insert("S3".into(), FakeBox::tp1());
        boxes.insert("S4".into(), FakeBox::tp1());
        std::fs::write(dir.join("switch.pinned.P12"), "1\n").unwrap();
    });
    rig_pin.tick().await;
    let pin_act = solver_action(&rig_pin, 3, &["P12", "P34"], 2, 3);
    assert_eq!(
        rig_pin.ctl.accept_solver_action(pin_act, 3),
        Err(StandDownReason::TargetUnfit)
    );
    assert!(!rig_pin.ctl.has_active_solver_action());

    // Garbage tp2.max_prompt_tokens must fail accept_solver_action via width_cap.
    let rig_cap = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("tp2.max_prompt_tokens"), "not-a-number\n").unwrap();
        boxes.insert("S1".into(), FakeBox::tp1());
        boxes.insert("S2".into(), FakeBox::tp1());
        boxes.insert("S3".into(), FakeBox::tp1());
        boxes.insert("S4".into(), FakeBox::tp1());
    });
    rig_cap.tick().await;
    let cap_act = solver_action(&rig_cap, 4, &["P12", "P34"], 2, 4);
    assert_eq!(
        rig_cap.ctl.accept_solver_action(cap_act, 4),
        Err(StandDownReason::TargetUnfit)
    );
    assert!(!rig_cap.ctl.has_active_solver_action());

    // Active restart marker on a target box must fail accept_solver_action outside the lock.
    let rig_rst = Rig::build(solver_group_cfg(), [1; 4], |dir, boxes| {
        std::fs::write(dir.join("restart.studio1"), "1\n").unwrap();
        boxes.insert("S1".into(), FakeBox::tp1());
        boxes.insert("S2".into(), FakeBox::tp1());
        boxes.insert("S3".into(), FakeBox::tp1());
        boxes.insert("S4".into(), FakeBox::tp1());
    });
    rig_rst.tick().await;
    let rst_act = solver_action(&rig_rst, 5, &["P12", "P34"], 2, 5);
    assert_eq!(
        rig_rst.ctl.accept_solver_action(rst_act, 5),
        Err(StandDownReason::TargetUnfit)
    );
    assert!(!rig_rst.ctl.has_active_solver_action());

    // Both absent or both whitespace-empty stay permissive for older builds.
    let mut inner = rig.ctl.lock();
    let g = rig.ctl.groups.iter().find(|g| g.name == "P12").unwrap();
    inner.polls.get_mut("S1").unwrap().report.as_mut().unwrap().build_id = None;
    inner.polls.get_mut("S2").unwrap().report.as_mut().unwrap().build_id = None;
    assert!(rig.ctl.fit_to_form(&inner, Some(g), false).is_ok());
    inner.polls.get_mut("S1").unwrap().report.as_mut().unwrap().build_id = Some(String::new());
    inner.polls.get_mut("S2").unwrap().report.as_mut().unwrap().build_id = Some("   ".to_string());
    assert!(rig.ctl.fit_to_form(&inner, Some(g), false).is_ok());
}

#[tokio::test]
async fn min_group_size_blocks_below_min_collapse_and_solver_targets() {
    // Transiently unfit pairs with min_group_size = 2 must hold T4 rather than collapsing to 4xTP1
    // or latching step_down = (0, ...).
    let mut cfg = group_cfg();
    cfg.min_group_size = 2;
    let rig = Rig::build(cfg, [1; 4], |_, boxes| {
        for n in NAMES {
            boxes.insert(n.into(), FakeBox::tp1());
        }
    });
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));

    // Drop room_mib so P12/P34 are transiently unfit for formation, and raise concurrency to 5.
    for n in NAMES {
        rig.with_box(n, |b| b.room_mib = 100);
    }
    rig.host.active.store(5, Ordering::Relaxed);
    rig.tick().await;
    rig.advance(31.0);
    rig.tick().await;
    assert_eq!(
        rig.formed(),
        only("T4", 1),
        "transiently unfit pairs must hold T4 instead of collapsing to 4xTP1"
    );

    // Solver mode with min_group_size = 4 must reject 2xTP2 targets in accept_solver_action.
    let mut scfg = solver_group_cfg();
    scfg.min_group_size = 4;
    let srig = Rig::build(scfg, [1; 4], |_, boxes| {
        for n in NAMES {
            boxes.insert(n.into(), FakeBox::tp1());
        }
    });
    srig.tick().await;
    let pair_act = solver_action(&srig, 1, &["P12", "P34"], 2, 1);
    assert_eq!(
        srig.ctl.accept_solver_action(pair_act, 1),
        Err(StandDownReason::TargetUnfit)
    );
    let tp1_act = solver_action(&srig, 2, &[], 1, 2);
    assert_eq!(
        srig.ctl.accept_solver_action(tp1_act, 2),
        Err(StandDownReason::TargetUnfit)
    );

    // Formed P12 in solver_switch_snapshot matches SwitchController::transfer_open (false while formed).
    let prig = Rig::with_pairs().await;
    let snap = prig.ctl.solver_switch_snapshot();
    let p12 = snap.groups.iter().find(|g| g.name == "P12").unwrap();
    assert!(p12.formed);
    assert!(!p12.transfer_open, "formed group transfer_open must match SwitchController::transfer_open");
}

#[tokio::test]
async fn sleeping_pair_resolves_grouped_startup_adoption_and_invalidates_credits_on_sleep() {
    let rig = Rig::build(group_cfg(), [1; 4], |_, boxes| {
        for n in NAMES {
            boxes.insert(n.into(), FakeBox::tp1());
        }
    });
    for n in ["S2", "S3", "S4"] {
        rig.host.sleeping.lock().unwrap().insert(n.into());
    }
    rig.tick().await;
    assert!(
        rig.ctl.is_adopted(),
        "grouped startup adoption must complete with S2-S4 sleeping"
    );
    assert_eq!(
        rig.ctl.member_wait_budget(Some("S3"), false),
        None,
        "resolved sleeping pair member must not stall requests for hold_max_s"
    );

    // Waking S2 -> polling awake -> re-entering sleep must drop admits and invalidate prompt credits.
    rig.host.sleeping.lock().unwrap().remove("S2");
    rig.tick().await;
    assert!(rig.ctl.admits("S2"));
    rig.host.credits_dropped.lock().unwrap().clear();
    rig.host.sleeping.lock().unwrap().insert("S2".into());
    assert!(!rig.ctl.admits("S2"));
    rig.ctl.poll_all().await;
    assert!(
        rig.host.credits_dropped.lock().unwrap().iter().any(|b| b == "S2"),
        "sleeping transition must invalidate pre-sleep prompt credits"
    );
}

#[tokio::test]
async fn demand_step_up_skips_when_preimport_leaves_cold_sessions_while_manual_forms() {
    let rig = Rig::build(group_cfg(), [1; 4], |_, boxes| {
        for n in NAMES {
            boxes.insert(n.into(), FakeBox::tp1());
        }
    });
    // Start in 4xTP1 with 2 active sessions so automatic demand wants to form 2xTP2 (P12 + P34).
    rig.host.active.store(2, Ordering::Relaxed);
    *rig.host.preimport_from_hook.lock().unwrap() = Some(Arc::new(|_leader, _sources, _| {
        json!({"enabled": true, "candidates": 1, "moved": 0, "cold": 1})
    }));

    rig.tick().await;
    rig.advance(31.0);
    rig.tick().await;

    assert!(
        rig.formed().is_empty(),
        "automatic demand step-up must stay in TP1 when preimport leaves warm sessions cold"
    );
    let skipped = rig.host.events.lock().unwrap().iter().any(|e| {
        e.get("event").and_then(Value::as_str) == Some("switch_skipped")
            && e.get("reason").and_then(Value::as_str) == Some("preimport_cold")
    });
    assert!(skipped, "must emit switch_skipped with reason preimport_cold");

    // Explicit manual operator pin MUST still form even if preimport reports cold > 0.
    rig.advance(group_cfg().backoff_s + 1.0);
    rig.ctl.set_manual_mode("tp2").expect("manual tp2");
    rig.tick().await;
    assert_eq!(rig.ctl.layout_mode_n().0, "tp2", "manual tp2 must still form even when preimport reports cold > 0");

    // Returning to auto with active=1 (2xTP2 -> TP4 handoff) MUST NOT strand the cluster in 4xTP1
    // even if preimport leaves a cold session; nor may untagged-only cold keys block TP1 -> TP2.
    rig.ctl.set_manual_mode("auto").expect("return to auto");
    rig.host.active.store(1, Ordering::Relaxed);
    rig.advance(HOLD_S + 1.0);
    rig.tick().await;
    assert_eq!(
        rig.ctl.layout_mode_n().0,
        "tp4",
        "2xTP2 -> TP4 handoff must not strand cluster in 4xTP1"
    );

    // Untagged-only cold count (`candidates == untagged == 1, moved == 0`) must NOT block TP1 -> TP2.
    let rig2 = Rig::build(group_cfg(), [1; 4], |_, boxes| {
        for n in NAMES {
            boxes.insert(n.into(), FakeBox::tp1());
        }
    });
    rig2.host.active.store(2, Ordering::Relaxed);
    *rig2.host.preimport_from_hook.lock().unwrap() = Some(Arc::new(|_leader, _sources, _| {
        json!({"enabled": true, "candidates": 1, "moved": 0, "cold": 1, "untagged": 1})
    }));
    rig2.tick().await;
    rig2.advance(HOLD_S + 1.0);
    rig2.tick().await;
    assert_eq!(
        rig2.ctl.layout_mode_n().0,
        "tp2",
        "untagged-only cold count must not block automatic TP1 -> TP2 step-up"
    );
}

#[tokio::test]
async fn mixed_floor_keeps_two_pairs_only_while_a_long_prefill_runs_beside_decodes() {
    let mut cfg = group_cfg();
    cfg.mixed_min_group_size = 2;
    let rig = Rig::build(cfg, [1; 4], |_, _| {});

    rig.host.long_prefills.store(1, Ordering::Relaxed);
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1), "a solo long prefill takes TP4");

    rig.settle(16).await;
    assert_eq!(rig.formed(), pairs(2, 3), "mixed load keeps prefill and decode apart");

    rig.host.long_prefills.store(0, Ordering::Relaxed);
    rig.settle(16).await;
    assert!(rig.formed().is_empty(), "pure high-concurrency decode scales out to TP1");
}

#[tokio::test]
async fn mixed_floor_holds_tp4_while_pairs_are_unfit() {
    let mut cfg = group_cfg();
    cfg.mixed_min_group_size = 2;
    let rig = Rig::build(cfg, [1; 4], |_, _| {});
    rig.host.long_prefills.store(1, Ordering::Relaxed);
    rig.settle(1).await;
    assert_eq!(rig.formed(), only("T4", 1));

    for n in NAMES {
        rig.with_box(n, |b| b.room_mib = 100);
    }
    rig.settle(5).await;
    assert_eq!(rig.formed(), only("T4", 1), "unfit pairs must not collapse a mixed load to 4xTP1");
}

#[tokio::test]
async fn mixed_floor_overrides_a_stale_tp1_step_down_latch() {
    let mut cfg = group_cfg();
    cfg.mixed_min_group_size = 2;
    let rig = Rig::build(cfg, [1; 4], |_, _| {});
    rig.ctl.inner.lock().unwrap().control.set_step_down(Some((0, f64::MAX)));
    rig.host.long_prefills.store(1, Ordering::Relaxed);
    rig.settle(16).await;
    assert_eq!(rig.formed(), pairs(1, 2));
}

#[tokio::test]
async fn solver_targets_and_snapshot_respect_the_mixed_floor() {
    let mut cfg = solver_group_cfg();
    cfg.mixed_min_group_size = 2;
    let rig = Rig::build(cfg, [1; 4], |_, boxes| {
        for n in NAMES {
            boxes.insert(n.into(), FakeBox::tp1());
        }
    });
    rig.tick().await;
    rig.host.active.store(5, Ordering::Relaxed);
    assert_eq!(rig.ctl.solver_switch_snapshot().width_floor, 1);

    rig.host.long_prefills.store(1, Ordering::Relaxed);
    assert_eq!(rig.ctl.solver_switch_snapshot().width_floor, 2);
    let tp1 = solver_action(&rig, 1, &[], 1, 1);
    assert_eq!(rig.ctl.accept_solver_action(tp1, 1), Err(StandDownReason::TargetUnfit));
    let pair = solver_action(&rig, 2, &["P12", "P34"], 2, 2);
    assert_eq!(rig.ctl.accept_solver_action(pair, 2), Ok(()));
}
