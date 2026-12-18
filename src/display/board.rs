//! Board state machine, Peaks learning, Dimmer (jiff TZ), and RGB888 dimming.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use jiff::tz::TimeZone;
use jiff::Timestamp;
use serde_json::{json, Map, Value};

use crate::display::canvas::Canvas;
use crate::display::layouts::{
    self, LatchJob, LatchStatus, Node, NodeState, HIST, LAYOUTS,
};
use crate::types::{unix_now_s, NodeMetrics};

pub const TTL_S: f64 = 10.0;
pub const TICK_S: f64 = 1.0;
pub const ROTATE_S: f64 = 15.0;
pub const BUSY_TPS: f64 = 0.5;
pub const LAST_S: f64 = 30.0;

pub const RATE_FIELDS: [&str; 6] = [
    "dec",
    "pre",
    "dec_last",
    "pre_last",
    "dec_last_age",
    "pre_last_age",
];

pub const HALF_LIFE_S: f64 = 3.0 * 86400.0;
pub const HOLD: usize = 3;
pub const LEARN_N: usize = 60;
pub const SAVE_EVERY_S: f64 = 60.0;

pub const NIGHT_FLOOR: u8 = 40;
pub const FLOOR_SLOPE: f64 = 0.5;
pub const MIN_SLOPE: f64 = 0.025;
pub const CONTENT_MIN: u8 = 50;

pub type Clock = Arc<dyn Fn() -> f64 + Send + Sync>;

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Default wall-clock Unix timestamp provider.
pub fn system_clock() -> Clock {
    Arc::new(unix_now_s)
}

/// Expand leading `~` or `~/` using `HOME`.
pub(crate) fn expand_user(path: &str) -> PathBuf {
    if path == "~" {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home);
        }
    } else if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(path)
}

/// Atomically write `bytes` to `path` with mode `0600` on Unix.
pub(crate) fn atomic_write_bytes(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        "{}.{}.{}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("state"),
        std::process::id(),
        seq
    );
    let tmp_path = path.with_file_name(tmp_name);

    let mut opts = OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }

    let res = (|| -> std::io::Result<()> {
        let mut f = opts.open(&tmp_path)?;
        f.write_all(bytes)?;
        f.flush()?;
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    })();

    if res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    res
}

/// Parse a JSON value as a finite clamped number (rejecting bools/NaN/Inf).
pub fn number(v: Option<&Value>, lo: f64, hi: f64) -> Option<f64> {
    let val = v?;
    let f = val.as_f64()?;
    if !f.is_finite() {
        return None;
    }
    Some(f.clamp(lo, hi))
}

#[inline]
fn clamp_finite(v: Option<f64>, lo: f64, hi: f64) -> Option<f64> {
    v.filter(|x| x.is_finite()).map(|x| x.clamp(lo, hi))
}

#[derive(Debug, Clone, PartialEq)]
pub struct PeakEntry {
    pub value: f64,
    pub updated_at: f64,
    pub count: u64,
}

/// Each metric's usual peak, learned by watching consecutive live samples.
#[derive(Clone)]
pub struct Peaks {
    pub path: Option<String>,
    clock: Clock,
    pub peak: HashMap<(String, String), PeakEntry>,
    runs: HashMap<(String, String), (u64, VecDeque<f64>)>,
    pub dirty: bool,
    pub saved_at: f64,
    pub failing: bool,
}

impl Peaks {
    pub fn new(path: Option<String>, clock: Clock) -> Self {
        let mut peaks = Self {
            path: path.clone(),
            clock,
            peak: HashMap::new(),
            runs: HashMap::new(),
            dirty: false,
            saved_at: 0.0,
            failing: false,
        };
        if path.as_deref().is_some_and(|p| !p.is_empty()) {
            peaks.load();
        }
        peaks
    }

    #[inline]
    fn decayed(&self, entry: &PeakEntry, now: f64) -> f64 {
        entry.value * 0.5f64.powf((now - entry.updated_at).max(0.0) / HALF_LIFE_S)
    }

    pub fn observe(&mut self, key: &str, metric: &str, value: Option<f64>, tick: u64) {
        let Some(val) = value else {
            return;
        };
        if !val.is_finite() || val <= 0.0 {
            return;
        }
        let slot = (key.to_string(), metric.to_string());
        let run = self
            .runs
            .entry(slot.clone())
            .or_insert_with(|| (tick, VecDeque::with_capacity(HOLD)));
        if run.0 != tick.saturating_sub(1) {
            run.1.clear();
        }
        run.0 = tick;
        if run.1.len() == HOLD {
            run.1.pop_front();
        }
        run.1.push_back(val);
        if run.1.len() < HOLD {
            return;
        }
        let held = run.1.iter().copied().fold(f64::INFINITY, f64::min);
        let now = (self.clock)();
        match self.peak.get_mut(&slot) {
            None => {
                self.peak.insert(
                    slot,
                    PeakEntry {
                        value: held,
                        updated_at: now,
                        count: 1,
                    },
                );
            }
            Some(entry) => {
                let prev = entry.value * 0.5f64.powf((now - entry.updated_at).max(0.0) / HALF_LIFE_S);
                entry.value = prev.max(held);
                entry.updated_at = now;
                entry.count += 1;
            }
        }
        self.dirty = true;
    }

    pub fn get(&self, key: &str, metric: &str, seed: Option<f64>) -> Option<f64> {
        let entry = self.peak.get(&(key.to_string(), metric.to_string()))?;
        if entry.count < LEARN_N as u64 {
            return seed;
        }
        Some(self.decayed(entry, (self.clock)()))
    }

    pub fn dump_peaks(&self) -> Map<String, Value> {
        let mut out = Map::new();
        for ((k, m), e) in &self.peak {
            out.insert(
                format!("{}|{}", k, m),
                json!([e.value, e.updated_at, e.count]),
            );
        }
        out
    }

    pub fn load_peaks(&mut self, raw: &Value) {
        let Some(obj) = raw.as_object() else {
            return;
        };
        for (name, entry) in obj {
            let Some((key, metric)) = name.rsplit_once('|') else {
                continue;
            };
            if key.is_empty() || metric.is_empty() {
                continue;
            }
            let Some(arr) = entry.as_array() else {
                continue;
            };
            if arr.len() != 3 {
                continue;
            }
            let Some(v0) = arr[0].as_f64().filter(|x| x.is_finite() && *x > 0.0) else {
                continue;
            };
            let Some(v1) = arr[1].as_f64().filter(|x| x.is_finite()) else {
                continue;
            };
            let Some(v2) = arr[2]
                .as_f64()
                .filter(|x| x.is_finite() && *x >= 0.0)
            else {
                continue;
            };
            self.peak.insert(
                (key.to_string(), metric.to_string()),
                PeakEntry {
                    value: v0,
                    updated_at: v1,
                    count: v2 as u64,
                },
            );
        }
    }

    pub fn save_if_due(&mut self) -> bool {
        let now = (self.clock)();
        let Some(ref p) = self.path else {
            return false;
        };
        if p.is_empty() || !self.dirty || (now - self.saved_at) < SAVE_EVERY_S {
            return false;
        }
        let body = json!({ "peaks": self.dump_peaks() });
        let bytes = match serde_json::to_vec(&body) {
            Ok(b) => b,
            Err(_) => {
                self.failing = true;
                return false;
            }
        };
        let path = expand_user(p);
        if atomic_write_bytes(&path, &bytes).is_err() {
            self.failing = true;
            return false;
        }
        self.dirty = false;
        self.saved_at = now;
        self.failing = false;
        true
    }

    pub fn load(&mut self) {
        let Some(ref p) = self.path else {
            return;
        };
        let path = expand_user(p);
        let Ok(raw_bytes) = std::fs::read(&path) else {
            return;
        };
        let Ok(Value::Object(mut doc)) = serde_json::from_slice::<Value>(&raw_bytes) else {
            return;
        };
        if let Some(peaks_val) = doc.remove("peaks") {
            self.load_peaks(&peaks_val);
        }
    }
}

#[derive(Debug, Clone)]
struct AgentReport {
    gpu: Option<f64>,
    mem_gb: Option<f64>,
    mem_total_gb: Option<f64>,
    running: Option<f64>,
    dec: Option<f64>,
    pre: Option<f64>,
    dec_last: Option<f64>,
    pre_last: Option<f64>,
    dec_last_age: Option<f64>,
    pre_last_age: Option<f64>,
    temp: Option<f64>,
    watts: Option<f64>,
    cpu: Option<f64>,
    chip: Option<String>,
    cpu_cores: Option<u32>,
    gpu_cores: Option<u32>,
    worker: bool,
    follows: Option<String>,
    latch: Option<LatchStatus>,
    rdma_ports: Option<BTreeMap<String, String>>,
}

fn trunc_str(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    let mut out = String::new();
    for (i, ch) in trimmed.chars().enumerate() {
        if i >= max_chars {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

fn parse_latch_status(val: Option<&Value>) -> Option<LatchStatus> {
    let obj = val?.as_object()?;
    let process_latch = obj
        .get("process_latch")
        .or_else(|| obj.get("processLatch"))
        .and_then(|v| v.as_str())
        .map(|s| trunc_str(s, 32))
        .filter(|s| !s.is_empty());
    let isolated = obj
        .get("isolated")
        .or_else(|| obj.get("isolatedTaskRunning"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let gpu_reserved = obj
        .get("gpu_reserved")
        .or_else(|| obj.get("gpuReserved"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let mut jobs = Vec::new();
    if let Some(arr) = obj.get("jobs").and_then(|v| v.as_array()) {
        for item in arr.iter().take(8) {
            let Some(j) = item.as_object() else {
                continue;
            };
            let Some(name) = j
                .get("name")
                .and_then(|v| v.as_str())
                .map(|s| trunc_str(s, 120))
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let state = j
                .get("state")
                .and_then(|v| v.as_str())
                .map(|s| trunc_str(s, 32))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "running".to_string());
            let classification = j
                .get("classification")
                .and_then(|v| v.as_str())
                .map(|s| trunc_str(s, 32))
                .filter(|s| !s.is_empty());
            let pid = j
                .get("pid")
                .and_then(|v| v.as_u64())
                .and_then(|n| u32::try_from(n).ok());
            let elapsed_s = j
                .get("elapsed_s")
                .or_else(|| j.get("elapsedSeconds"))
                .and_then(|v| v.as_f64())
                .filter(|x| x.is_finite() && *x >= 0.0 && *x <= 1e9);
            let owner = j
                .get("owner")
                .or_else(|| j.get("who"))
                .and_then(|v| v.as_str())
                .map(|s| trunc_str(s, 80))
                .filter(|s| !s.is_empty());
            let gpu = j.get("gpu").and_then(|v| v.as_bool());
            let cpu_cores = j
                .get("cpu_cores")
                .or_else(|| j.get("cpuCores"))
                .and_then(|v| v.as_u64())
                .and_then(|n| u32::try_from(n).ok());
            let memory_mib = j
                .get("memory_mib")
                .or_else(|| j.get("memoryMiB"))
                .and_then(|v| v.as_u64());
            let mode = j
                .get("mode")
                .and_then(|v| v.as_str())
                .map(|s| trunc_str(s, 32))
                .filter(|s| !s.is_empty());
            let blocked_by = j
                .get("blocked_by")
                .or_else(|| j.get("blockedBy"))
                .and_then(|v| v.as_str())
                .map(|s| trunc_str(s, 120))
                .filter(|s| !s.is_empty());
            jobs.push(LatchJob {
                name,
                state,
                classification,
                pid,
                elapsed_s,
                owner,
                gpu,
                cpu_cores,
                memory_mib,
                mode,
                blocked_by,
            });
        }
    }
    Some(LatchStatus {
        process_latch,
        isolated,
        gpu_reserved,
        jobs,
    })
}

fn parse_rdma_ports(val: Option<&Value>) -> Option<BTreeMap<String, String>> {
    let obj = val?.as_object()?;
    let mut out = BTreeMap::new();
    for (k, v) in obj.iter().take(64) {
        let dev = k.trim();
        let Some(raw_state) = v.as_str() else {
            continue;
        };
        let state = raw_state.trim().to_ascii_lowercase();
        if dev.is_empty() || dev.len() > 64 || state.is_empty() || state.len() > 32 {
            continue;
        }
        out.insert(dev.to_string(), state);
    }
    (!out.is_empty()).then_some(out)
}

/// Cluster display state machine supporting agent reports and backend sampler fallback.
pub struct Board {
    pub names: Vec<String>,
    clock: Clock,
    pub ttl_s: f64,
    pub rotate_s: f64,
    reports: HashMap<String, AgentReport>,
    seen: HashMap<String, f64>,
    sampler_reports: HashMap<String, NodeMetrics>,
    sampler_seen: HashMap<String, f64>,
    hist: HashMap<String, VecDeque<(f64, f64, f64)>>,
    pub pinned: String,
    pub rotation: Vec<String>,
    pub started: f64,
    pub peaks: Peaks,
    pub ticks: u64,
}

/// Atomic snapshot of node views, active sources, and observation timestamps.
pub struct NodesSnapshot {
    pub views: Vec<Node>,
    pub sources: HashMap<String, &'static str>,
    pub seen_at: HashMap<String, Option<f64>>,
    pub rates_seen_at: HashMap<String, Option<f64>>,
}

impl Board {
    pub fn new(
        names: Vec<String>,
        pinned: &str,
        rotation: Option<Vec<String>>,
        clock: Clock,
        peaks: Option<Peaks>,
        ttl_s: f64,
        rotate_s: f64,
    ) -> Result<Self, String> {
        if names.is_empty() {
            return Err("a board needs at least one node".to_string());
        }
        if pinned != "auto" && !LAYOUTS.contains(&pinned) {
            return Err(format!("unknown display layout: {:?}", pinned));
        }
        let mut hist = HashMap::with_capacity(names.len());
        for n in &names {
            hist.insert(n.clone(), VecDeque::with_capacity(HIST));
        }
        let rot = match rotation {
            Some(r) if !r.is_empty() => r,
            _ => LAYOUTS.iter().map(|s| (*s).to_string()).collect(),
        };
        let started = (clock)();
        let peaks = peaks.unwrap_or_else(|| Peaks::new(None, Arc::clone(&clock)));
        Ok(Self {
            names,
            clock,
            ttl_s,
            rotate_s,
            reports: HashMap::new(),
            seen: HashMap::new(),
            sampler_reports: HashMap::new(),
            sampler_seen: HashMap::new(),
            hist,
            pinned: pinned.to_string(),
            rotation: rot,
            started,
            peaks,
            ticks: 0,
        })
    }

    pub fn ingest(&mut self, body: &Value) -> Result<(), String> {
        let Some(name) = body.get("node").and_then(|v| v.as_str()) else {
            return Err("unknown node".to_string());
        };
        if !self.names.iter().any(|n| n == name) {
            return Err("unknown node".to_string());
        }
        let temp = body
            .get("temp")
            .and_then(|v| v.as_f64())
            .filter(|t| t.is_finite() && (10.0..=130.0).contains(t));
        let watts = body
            .get("watts")
            .and_then(|v| v.as_f64())
            .filter(|w| w.is_finite() && *w > 0.0 && *w <= 1000.0);
        let cpu = body
            .get("cpu")
            .and_then(|v| v.as_f64())
            .filter(|c| c.is_finite() && (0.0..=100.0).contains(c));
        let follows = body
            .get("follows")
            .and_then(|v| v.as_str())
            .filter(|f| self.names.iter().any(|n| n == *f))
            .map(|s| s.to_string());

        let report = AgentReport {
            gpu: number(body.get("gpu"), 0.0, 100.0),
            mem_gb: number(body.get("mem_gb"), 0.0, 1e9),
            mem_total_gb: number(body.get("mem_total_gb"), 0.0, 1e9),
            running: number(body.get("running"), 0.0, 1e9),
            dec: number(body.get("dec"), 0.0, 1e9),
            pre: number(body.get("pre"), 0.0, 1e9),
            dec_last: number(body.get("dec_last"), 0.0, 1e9),
            pre_last: number(body.get("pre_last"), 0.0, 1e9),
            dec_last_age: number(body.get("dec_last_age"), 0.0, 1e9),
            pre_last_age: number(body.get("pre_last_age"), 0.0, 1e9),
            temp,
            watts,
            cpu,
            chip: body
                .get("chip")
                .and_then(|v| v.as_str())
                .and_then(crate::hw::normalize_chip_name),
            cpu_cores: body
                .get("cpu_cores")
                .and_then(|v| v.as_u64())
                .and_then(|n| u32::try_from(n).ok())
                .filter(|&n| n > 0),
            gpu_cores: body
                .get("gpu_cores")
                .and_then(|v| v.as_u64())
                .and_then(|n| u32::try_from(n).ok())
                .filter(|&n| n > 0),
            worker: body.get("worker").and_then(|v| v.as_bool()) == Some(true),
            follows,
            latch: parse_latch_status(body.get("latch")),
            rdma_ports: parse_rdma_ports(body.get("rdma_ports")),
        };

        self.reports.insert(name.to_string(), report);
        self.seen.insert(name.to_string(), (self.clock)());
        Ok(())
    }

    pub fn apply_sampler_updates(&mut self, updates: Vec<(String, f64, NodeMetrics)>) {
        for (name, ts, nm) in updates {
            self.sampler_reports.insert(name.clone(), nm);
            self.sampler_seen.insert(name, ts);
        }
    }

    pub fn nodes(&self) -> Vec<Node> {
        self.nodes_snapshot().views
    }

    pub fn nodes_with_sources(&self) -> (Vec<Node>, HashMap<String, &'static str>) {
        let snap = self.nodes_snapshot();
        (snap.views, snap.sources)
    }

    /// Atomically snapshot node views, active sources, and observation timestamps from the same state.
    pub fn nodes_snapshot(&self) -> NodesSnapshot {
        let now = (self.clock)();
        let mut views = Vec::with_capacity(self.names.len());
        let mut sources = HashMap::with_capacity(self.names.len());
        let mut seen_at = HashMap::with_capacity(self.names.len());
        for n in &self.names {
            let (view, src) = self.view_with_source(n, now);
            let ts = match src {
                "agent" => self.seen.get(n).copied(),
                "sampler" => self.sampler_seen.get(n).copied(),
                _ => None,
            };
            views.push(view);
            sources.insert(n.clone(), src);
            seen_at.insert(n.clone(), ts);
        }
        let mut rates_seen_at = seen_at.clone();
        self.mirror_snapshot(&mut views, &seen_at, &mut rates_seen_at);
        self.attach_peaks(&mut views);
        NodesSnapshot {
            views,
            sources,
            seen_at,
            rates_seen_at,
        }
    }

    pub fn peak_key(view: &Node, views: &[Node]) -> String {
        let leader = view.tp.as_deref().unwrap_or(&view.name);
        let followers = views
            .iter()
            .filter(|v| v.tp.as_deref() == Some(leader))
            .count();
        format!("{}/{}", leader, 1 + followers)
    }

    fn attach_peaks(&self, views: &mut [Node]) {
        let snapshot: Vec<Node> = views.to_vec();
        for v in views.iter_mut() {
            if v.fresh() {
                let key = Self::peak_key(v, &snapshot);
                v.dec_peak = self.peaks.get(&key, "dec", None);
                v.pre_peak = self.peaks.get(&key, "pre", None);
            }
        }
    }

    fn mirror_snapshot(
        &self,
        views: &mut [Node],
        seen_at: &HashMap<String, Option<f64>>,
        rates_seen_at: &mut HashMap<String, Option<f64>>,
    ) {
        let is_worker: HashMap<&str, bool> = self
            .names
            .iter()
            .map(|n| {
                (
                    n.as_str(),
                    self.reports.get(n).is_some_and(|r| r.worker),
                )
            })
            .collect();

        // Snapshot servers before mutating followers; keep each follower's own seen_at intact
        // and record the leader's observation timestamp separately in rates_seen_at.
        let snapshot: Vec<Node> = views.to_vec();
        let mut busiest: Option<&Node> = None;
        for s in &snapshot {
            if s.fresh() && !is_worker.get(s.name.as_str()).copied().unwrap_or(false) {
                match busiest {
                    None => busiest = Some(s),
                    Some(best) if s.activity() > best.activity() => busiest = Some(s),
                    _ => {}
                }
            }
        }

        for v in views.iter_mut() {
            let worker = is_worker.get(v.name.as_str()).copied().unwrap_or(false);
            if !worker || !v.fresh() {
                continue;
            }
            let named = self
                .reports
                .get(&v.name)
                .and_then(|r| r.follows.as_deref());
            let lead = match named {
                Some(target) => snapshot.iter().find(|s| s.name == target),
                None => busiest,
            };
            let Some(lead) = lead else {
                continue;
            };
            if !lead.fresh()
                || is_worker
                    .get(lead.name.as_str())
                    .copied()
                    .unwrap_or(false)
            {
                continue;
            }
            v.dec = lead.dec;
            v.pre = lead.pre;
            v.dec_last = lead.dec_last;
            v.pre_last = lead.pre_last;
            v.state = lead.state;
            v.tp = Some(lead.name.clone());
            let lead_ts = seen_at.get(&lead.name).copied().flatten();
            rates_seen_at.insert(v.name.clone(), lead_ts);
        }
    }

    fn hist_vec(&self, name: &str) -> Vec<(f64, f64, f64)> {
        self.hist
            .get(name)
            .map(|d| d.iter().copied().collect())
            .unwrap_or_default()
    }

    fn view_from_agent(&self, name: &str, now: f64) -> Node {
        let mut node = Node::new(name);
        node.hist = self.hist_vec(name);
        let seen_at = self.seen[name];
        let age = (now - seen_at).max(0.0) as i64;
        node.age = age;
        if (age as f64) > self.ttl_s {
            node.state = NodeState::Stale;
            return node;
        }
        let r = &self.reports[name];
        node.gpu = r.gpu;
        node.dec = r.dec;
        node.pre = r.pre;
        node.temp = r.temp;
        node.watts = r.watts;
        node.cpu = r.cpu;
        node.dec_last = r.dec_last;
        node.pre_last = r.pre_last;
        node.mem_total_gb = r.mem_total_gb.filter(|v| v.is_finite() && *v > 0.0);
        node.chip = r.chip.clone();
        node.cpu_cores = r.cpu_cores;
        node.gpu_cores = r.gpu_cores;
        node.latch = r.latch.clone();
        node.rdma_ports = r.rdma_ports.clone();
        if let (Some(mem_gb), Some(mem_total)) = (r.mem_gb, r.mem_total_gb) {
            if mem_total != 0.0 {
                node.mem = Some((100.0 * mem_gb / mem_total).min(100.0));
            }
        }
        let busy = r.running.unwrap_or(0.0) > 0.0
            || node.dec.unwrap_or(0.0) > BUSY_TPS
            || node.pre.unwrap_or(0.0) > BUSY_TPS;
        node.state = if busy { NodeState::Live } else { NodeState::Idle };
        let elapsed = now - seen_at;
        if r.dec_last_age.is_none_or(|a| a + elapsed > LAST_S) {
            node.dec_last = None;
        }
        if r.pre_last_age.is_none_or(|a| a + elapsed > LAST_S) {
            node.pre_last = None;
        }
        node
    }

    fn view_from_sampler(&self, name: &str, now: f64) -> Node {
        let mut node = Node::new(name);
        node.hist = self.hist_vec(name);
        let seen_at = self.sampler_seen[name];
        let age = (now - seen_at).max(0.0) as i64;
        node.age = age;
        if (age as f64) > self.ttl_s {
            node.state = NodeState::Stale;
            return node;
        }
        let r = &self.sampler_reports[name];
        node.gpu = clamp_finite(r.gpu_pct, 0.0, 100.0);
        node.dec = clamp_finite(r.decode_tps, 0.0, 1e9);
        node.pre = clamp_finite(r.prefill_tps, 0.0, 1e9);
        node.dec_last = clamp_finite(r.decode_last, 0.0, 1e9);
        node.pre_last = clamp_finite(r.prefill_last, 0.0, 1e9);
        let mem_gb = clamp_finite(r.mem_gb, 0.0, 1e9);
        let mem_total = clamp_finite(r.mem_total_gb, 0.0, 1e9);
        node.mem_total_gb = mem_total.filter(|v| *v > 0.0);
        if let (Some(mgb), Some(mtot)) = (mem_gb, mem_total) {
            if mtot != 0.0 {
                node.mem = Some((100.0 * mgb / mtot).min(100.0));
            }
        }
        let busy = r.busy
            || node.dec.unwrap_or(0.0) > BUSY_TPS
            || node.pre.unwrap_or(0.0) > BUSY_TPS;
        node.state = if busy { NodeState::Live } else { NodeState::Idle };
        let elapsed = now - seen_at;
        let dec_age = clamp_finite(r.decode_last_age, 0.0, 1e9);
        if dec_age.is_none_or(|a| a + elapsed > LAST_S) {
            node.dec_last = None;
        }
        let pre_age = clamp_finite(r.prefill_last_age, 0.0, 1e9);
        if pre_age.is_none_or(|a| a + elapsed > LAST_S) {
            node.pre_last = None;
        }
        node
    }

    fn view_with_source(&self, name: &str, now: f64) -> (Node, &'static str) {
        let has_agent = self.seen.contains_key(name);
        let has_sampler = self.sampler_seen.contains_key(name);
        if has_agent {
            let agent_view = self.view_from_agent(name, now);
            if agent_view.fresh() {
                return (agent_view, "agent");
            }
            if has_sampler {
                let sampler_view = self.view_from_sampler(name, now);
                if sampler_view.fresh() || self.sampler_seen[name] > self.seen[name] {
                    return (sampler_view, "sampler");
                }
            }
            return (agent_view, "agent");
        }
        if has_sampler {
            return (self.view_from_sampler(name, now), "sampler");
        }
        let mut node = Node::new(name);
        node.hist = self.hist_vec(name);
        (node, "none")
    }

    pub fn tick(&mut self) -> Vec<Node> {
        self.ticks += 1;
        let views = self.nodes();
        for n in &views {
            if n.fresh() {
                if let Some(q) = self.hist.get_mut(&n.name) {
                    if q.len() == HIST {
                        q.pop_front();
                    }
                    q.push_back((n.dec.unwrap_or(0.0), n.gpu.unwrap_or(0.0), n.pre.unwrap_or(0.0)));
                }
            }
            if n.state == NodeState::Live && n.tp.is_none() {
                let key = Self::peak_key(n, &views);
                self.peaks.observe(&key, "dec", n.dec, self.ticks);
                self.peaks.observe(&key, "pre", n.pre, self.ticks);
            }
        }
        views
    }

    pub fn layout(&self, now: Option<f64>) -> String {
        if self.pinned != "auto" {
            return self.pinned.clone();
        }
        let now = now.unwrap_or_else(|| (self.clock)());
        let rotate_s = if self.rotate_s > 0.0 {
            self.rotate_s
        } else {
            ROTATE_S
        };
        let slot = ((now - self.started) / rotate_s).floor();
        let idx = if slot >= 0.0 {
            (slot as usize) % self.rotation.len()
        } else {
            0
        };
        self.rotation[idx].clone()
    }

    pub fn pin(&mut self, name: &str) -> bool {
        if name != "auto" && !LAYOUTS.contains(&name) {
            return false;
        }
        self.pinned = name.to_string();
        true
    }

    pub fn frame(&self) -> Result<(String, Canvas), String> {
        let name = self.layout(None);
        let canvas = layouts::render(&name, &self.nodes())?;
        Ok((name, canvas))
    }
}

/// Scales mirrored frames in a daily window: `HH:MM-HH:MM@LEVEL[:FLOOR]`, evaluated via `jiff::tz::TimeZone`.
#[derive(Debug, Clone)]
pub struct Dimmer {
    pub start: u32,
    pub end: u32,
    pub level: f64,
    pub floor: u8,
    pub tz: TimeZone,
}

fn parse_hhmm(s: &str) -> Option<u32> {
    let (h_str, m_str) = s.split_once(':')?;
    if !(1..=2).contains(&h_str.len())
        || m_str.len() != 2
        || !h_str.bytes().all(|b| b.is_ascii_digit())
        || !m_str.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let h: u32 = h_str.parse().ok()?;
    let m: u32 = m_str.parse().ok()?;
    if h > 23 || m > 59 {
        return None;
    }
    Some(h * 60 + m)
}

fn parse_level(s: &str) -> Option<f64> {
    let mut parts = s.split('.');
    let int_part = parts.next()?;
    if int_part.len() != 1 || !int_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if let Some(frac) = parts.next() {
        if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) || parts.next().is_some() {
            return None;
        }
    }
    let level: f64 = s.parse().ok()?;
    if !level.is_finite() {
        return None;
    }
    Some(level)
}

impl Dimmer {
    pub fn new(spec: &str, tz: &str) -> Result<Self, String> {
        let err_fmt = || {
            format!(
                "dim spec {:?} is not HH:MM-HH:MM@LEVEL[:FLOOR], for example 20:00-07:30@0.25",
                spec
            )
        };
        let (times, rest) = spec.split_once('@').ok_or_else(err_fmt)?;
        let (start_s, end_s) = times.split_once('-').ok_or_else(err_fmt)?;
        let start = parse_hhmm(start_s).ok_or_else(|| {
            format!(
                "dim spec {:?} has invalid or out-of-range clock time",
                spec
            )
        })?;
        let end = parse_hhmm(end_s).ok_or_else(|| {
            format!(
                "dim spec {:?} has invalid or out-of-range clock time",
                spec
            )
        })?;

        let (level_s, floor_s) = match rest.split_once(':') {
            Some((l, f)) => (l, Some(f)),
            None => (rest, None),
        };
        let level = parse_level(level_s).ok_or_else(err_fmt)?;
        let floor: u8 = match floor_s {
            None => NIGHT_FLOOR,
            Some(fs) => {
                if !(1..=3).contains(&fs.len()) || !fs.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(err_fmt());
                }
                let parsed: u16 = fs.parse().map_err(|_| err_fmt())?;
                if parsed > 255 {
                    return Err(format!("dim floor {} must be 0 to 255", parsed));
                }
                parsed as u8
            }
        };

        if start == end {
            return Err(format!(
                "dim spec {:?} starts and ends at the same minute",
                spec
            ));
        }
        if level <= 0.0 || level > 1.0 {
            return Err(format!(
                "dim level {} must be above 0 and at most 1",
                level
            ));
        }

        let tz_name = if tz.is_empty() { "UTC" } else { tz };
        let parsed_tz = TimeZone::get(tz_name)
            .map_err(|_| format!("unknown time zone {:?}", tz))?;

        Ok(Self {
            start,
            end,
            level,
            floor,
            tz: parsed_tz,
        })
    }

    pub fn factor(&self, now: f64) -> f64 {
        let secs = now.floor() as i64;
        let Ok(ts) = Timestamp::from_second(secs) else {
            return 1.0;
        };
        let zoned = ts.to_zoned(self.tz.clone());
        let minute = (zoned.hour() as u32) * 60 + (zoned.minute() as u32);
        let inside = if self.start < self.end {
            self.start <= minute && minute < self.end
        } else {
            minute >= self.start || minute < self.end
        };
        if inside {
            self.level
        } else {
            1.0
        }
    }
}

/// Dim a raw RGB888 byte buffer by brightest channel with a content luminance floor.
pub fn dim_image(rgb: &[u8], factor: f64, floor: u8) -> Vec<u8> {
    if factor >= 1.0 {
        return rgb.to_vec();
    }
    let mut out = rgb.to_vec();
    let slope = (factor * FLOOR_SLOPE).max(MIN_SLOPE);
    let floor_f = floor as f64;
    let content_min_f = CONTENT_MIN as f64;

    for px in out.as_chunks_mut::<3>().0 {
        let (r, g, b) = (px[0], px[1], px[2]);
        if r == 0 && g == 0 && b == 0 {
            continue;
        }
        let top_u8 = r.max(g).max(b);
        let top = top_u8 as f64;
        let mut target = factor * top;
        if top_u8 >= CONTENT_MIN {
            target = target.max(floor_f + (top - content_min_f) * slope);
        }
        let k = (target / top).min(1.0);
        px[0] = ((r as f64 * k + 0.5) as i32).clamp(0, 255) as u8;
        px[1] = ((g as f64 * k + 0.5) as i32).clamp(0, 255) as u8;
        px[2] = ((b as f64 * k + 0.5) as i32).clamp(0, 255) as u8;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    struct FakeClock(Arc<Mutex<f64>>);

    impl FakeClock {
        fn new(now: f64) -> (Self, Clock) {
            let cell = Arc::new(Mutex::new(now));
            let cell_cl = Arc::clone(&cell);
            let clk: Clock = Arc::new(move || *cell_cl.lock().unwrap());
            (Self(cell), clk)
        }

        fn advance(&self, secs: f64) {
            *self.0.lock().unwrap() += secs;
        }
    }

    #[test]
    fn board_ttl_absent_live_idle_stale_and_last_age() {
        let (clk_ctrl, clk) = FakeClock::new(1000.0);
        let mut board = Board::new(
            vec!["studio1".into(), "studio2".into()],
            "auto",
            None,
            clk,
            None,
            TTL_S,
            ROTATE_S,
        )
        .unwrap();

        let views = board.nodes();
        assert_eq!(views[0].state, NodeState::Absent);
        assert_eq!(views[1].state, NodeState::Absent);

        board
            .ingest(&json!({
                "node": "studio1", "gpu": 75, "mem_gb": 128, "mem_total_gb": 256,
                "dec": 40.0, "pre": 0.0, "running": 1,
                "dec_last": 35.0, "pre_last": 800.0, "dec_last_age": 2.0, "pre_last_age": 5.0,
                "temp": 60, "watts": 200, "cpu": 25,
            }))
            .unwrap();
        board
            .ingest(&json!({
                "node": "studio2", "gpu": 5, "mem_gb": 64, "mem_total_gb": 256,
                "dec": 0.0, "pre": 0.0, "running": 0,
                "dec_last": 50.0, "pre_last": 1000.0, "dec_last_age": 10.0, "pre_last_age": 28.0,
            }))
            .unwrap();

        let views = board.nodes();
        assert_eq!(views[0].state, NodeState::Live);
        assert_eq!(views[0].mem, Some(50.0));
        assert_eq!(views[1].state, NodeState::Idle);
        assert_eq!(views[1].dec_last, Some(50.0));
        assert_eq!(views[1].pre_last, Some(1000.0));

        // +5s -> pre_last_age (28+5=33 > 30) expires, dec_last (10+5=15) stays
        clk_ctrl.advance(5.0);
        let views = board.nodes();
        assert_eq!(views[1].state, NodeState::Idle);
        assert_eq!(views[1].dec_last, Some(50.0));
        assert_eq!(views[1].pre_last, None);

        // +6s -> age 11 > TTL_S (10) -> both become STALE
        clk_ctrl.advance(6.0);
        let views = board.nodes();
        assert_eq!(views[0].state, NodeState::Stale);
        assert_eq!(views[0].age, 11);
        assert_eq!(views[1].state, NodeState::Stale);
    }

    #[test]
    fn board_rotation_and_pin() {
        let (clk_ctrl, clk) = FakeClock::new(0.0);
        let mut board = Board::new(
            vec!["studio1".into()],
            "auto",
            None,
            clk,
            None,
            TTL_S,
            ROTATE_S,
        )
        .unwrap();

        assert_eq!(board.layout(None), "rows");
        clk_ctrl.advance(ROTATE_S);
        assert_eq!(board.layout(None), "cols");
        clk_ctrl.advance(ROTATE_S);
        assert_eq!(board.layout(None), "quad");
        clk_ctrl.advance(ROTATE_S);
        assert_eq!(board.layout(None), "spark");
        clk_ctrl.advance(ROTATE_S);
        assert_eq!(board.layout(None), "focus");
        clk_ctrl.advance(ROTATE_S);
        assert_eq!(board.layout(None), "rows");

        assert!(!board.pin("bogus"));
        assert!(board.pin("spark"));
        assert_eq!(board.layout(None), "spark");
        clk_ctrl.advance(ROTATE_S * 3.0);
        assert_eq!(board.layout(None), "spark");
        assert!(board.pin("auto"));
    }

    #[test]
    fn board_tp_worker_mirroring() {
        let (_clk_ctrl, clk) = FakeClock::new(1000.0);
        let mut board = Board::new(
            vec!["studio1".into(), "studio2".into(), "studio3".into()],
            "auto",
            None,
            clk,
            None,
            TTL_S,
            ROTATE_S,
        )
        .unwrap();

        board
            .ingest(&json!({"node": "studio1", "gpu": 80, "dec": 52.0, "pre": 400.0, "running": 1}))
            .unwrap();
        board
            .ingest(&json!({"node": "studio2", "gpu": 78, "worker": true, "follows": "studio1"}))
            .unwrap();
        board
            .ingest(&json!({"node": "studio3", "gpu": 79, "worker": true}))
            .unwrap();

        let views = board.nodes();
        assert_eq!(views[0].tp, None);
        assert_eq!(views[1].tp.as_deref(), Some("studio1"));
        assert_eq!(views[1].dec, Some(52.0));
        assert_eq!(views[1].state, NodeState::Live);
        assert_eq!(views[2].tp.as_deref(), Some("studio1"));
        assert_eq!(views[2].dec, Some(52.0));
    }

    #[test]
    fn peaks_hold_learn_decay_and_serialization() {
        let (clk_ctrl, clk) = FakeClock::new(1000.0);
        let mut p = Peaks::new(None, Arc::clone(&clk));

        p.observe("studio1/1", "dec", Some(500.0), 1);
        p.observe("studio1/1", "dec", Some(500.0), 2);
        assert_eq!(p.get("studio1/1", "dec", None), None);

        p.observe("studio1/1", "dec", Some(100.0), 4);
        assert_eq!(p.get("studio1/1", "dec", None), None);

        for tick in (10u64..).take(HOLD + LEARN_N - 1) {
            p.observe("studio1/1", "dec", Some(120.0), tick);
        }
        let val = p.get("studio1/1", "dec", None).unwrap();
        assert!((val - 120.0).abs() < 1e-3);

        clk_ctrl.advance(HALF_LIFE_S);
        let decayed = p.get("studio1/1", "dec", None).unwrap();
        assert!((decayed - 60.0).abs() < 1e-2);

        let dumped = Value::Object(p.dump_peaks());
        let mut p2 = Peaks::new(None, Arc::clone(&clk));
        p2.load_peaks(&dumped);
        let loaded = p2.get("studio1/1", "dec", None).unwrap();
        assert!((loaded - 60.0).abs() < 1e-2);

        let mut p3 = Peaks::new(None, clk);
        p3.load_peaks(&json!({
            "bad": [1, 2, 3],
            "a|b": "not-a-list",
            "c|d": [-5, 1000, 60]
        }));
        assert!(p3.peak.is_empty());
    }

    #[test]
    fn dimmer_validation_midnight_wrap_and_jiff_tz() {
        assert!(Dimmer::new("bad-spec", "UTC").is_err());
        assert!(Dimmer::new("25:00-07:00@0.5", "UTC").is_err());
        assert!(Dimmer::new("20:00-20:00@0.5", "UTC").is_err());
        assert!(Dimmer::new("20:00-07:00@0.0", "UTC").is_err());
        assert!(Dimmer::new("20:00-07:00@1.5", "UTC").is_err());
        assert!(Dimmer::new("20:00-07:00@0.5:300", "UTC").is_err());
        assert!(Dimmer::new("20:00-07:00@0.5", "Mars/Olympus").is_err());

        let d = Dimmer::new("20:00-07:30@0.25:40", "UTC").unwrap();
        // 2026-01-01 22:00:00 UTC -> 1767304800
        let t_22 = "2026-01-01T22:00:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_second() as f64;
        let t_03 = "2026-01-02T03:15:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_second() as f64;
        let t_0730 = "2026-01-02T07:30:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_second() as f64;
        let t_12 = "2026-01-02T12:00:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_second() as f64;

        assert_eq!(d.factor(t_22), 0.25);
        assert_eq!(d.factor(t_03), 0.25);
        assert_eq!(d.factor(t_0730), 1.0);
        assert_eq!(d.factor(t_12), 1.0);

        // Verify non-UTC IANA timezone evaluation without mutating process TZ
        let d_ny = Dimmer::new("20:00-07:30@0.3", "America/New_York").unwrap();
        // 2026-01-02 01:30:00 UTC = 2026-01-01 20:30:00 EST (inside 20:00-07:30)
        let t_ny_night = "2026-01-02T01:30:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_second() as f64;
        // 2026-01-02 15:00:00 UTC = 2026-01-02 10:00:00 EST (outside)
        let t_ny_day = "2026-01-02T15:00:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_second() as f64;
        assert_eq!(d_ny.factor(t_ny_night), 0.3);
        assert_eq!(d_ny.factor(t_ny_day), 1.0);
    }

    #[test]
    fn dim_image_floor_behavior() {
        let mut buf = vec![0u8; 128 * 64 * 3];
        buf[0..3].copy_from_slice(&[0, 0, 0]); // black
        buf[3..6].copy_from_slice(&[30, 30, 30]); // < CONTENT_MIN
        buf[6..9].copy_from_slice(&[95, 95, 95]); // >= CONTENT_MIN
        buf[9..12].copy_from_slice(&[235, 235, 235]); // >= CONTENT_MIN

        assert_eq!(dim_image(&buf, 1.0, NIGHT_FLOOR), buf);

        let out = dim_image(&buf, 0.25, NIGHT_FLOOR);
        assert_eq!(out.len(), buf.len());
        assert_eq!(&out[0..3], &[0, 0, 0]);
        assert_eq!(&out[3..6], &[8, 8, 8]);
        assert!(out[6] >= NIGHT_FLOOR);
        assert!(out[9] > out[6]);
        assert!(out[9] <= 235);
    }

    #[test]
    fn rdma_ports_ingest_and_stale_expiry() {
        let now = Arc::new(std::sync::Mutex::new(1000.0_f64));
        let clk_now = Arc::clone(&now);
        let clk: Clock = Arc::new(move || *clk_now.lock().unwrap());
        let mut board = Board::new(
            vec!["studio2".to_string()],
            "rows",
            None,
            clk,
            None,
            10.0,
            15.0,
        )
        .unwrap();
        board
            .ingest(&json!({
                "node": "studio2",
                "gpu": 5.0,
                "rdma_ports": {"rdma_en2": "ACTIVE", "rdma_en3": "down", "": "bad"}
            }))
            .unwrap();
        let fresh = &board.nodes()[0];
        let rp = fresh.rdma_ports.as_ref().expect("fresh rdma_ports");
        assert_eq!(rp.get("rdma_en2").map(String::as_str), Some("active"));
        assert_eq!(rp.get("rdma_en3").map(String::as_str), Some("down"));
        assert!(!rp.contains_key(""));

        *now.lock().unwrap() = 1020.0;
        let stale = &board.nodes()[0];
        assert_eq!(stale.state, NodeState::Stale);
        assert!(stale.rdma_ports.is_none());
    }
}
