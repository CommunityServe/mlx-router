//! Board state machine, Peaks learning, Dimmer (jiff TZ), and RGB888 dimming.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

use jiff::tz::TimeZone;
use jiff::Timestamp;
use serde_json::{json, Map, Value};

use crate::display::layouts::{LatchJob, LatchStatus, Node, NodeState, HIST, LAYOUTS};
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

/// Default wall-clock Unix timestamp provider.
pub fn system_clock() -> Clock {
    Arc::new(unix_now_s)
}

/// Parse a JSON value as a finite clamped number (rejecting bools/NaN/Inf).
pub fn number(v: Option<&Value>, lo: f64, hi: f64) -> Option<f64> {
    clamp_finite(v.and_then(Value::as_f64), lo, hi)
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

impl PeakEntry {
    fn decayed(&self, now: f64) -> f64 {
        self.value * 0.5f64.powf((now - self.updated_at).max(0.0) / HALF_LIFE_S)
    }
}

/// Each metric's usual peak, learned by watching consecutive live samples.
#[derive(Clone)]
pub struct Peaks {
    clock: Clock,
    pub peak: HashMap<(String, String), PeakEntry>,
    runs: HashMap<(String, String), (u64, VecDeque<f64>)>,
    pub dirty: bool,
}

impl Peaks {
    pub fn new(clock: Clock) -> Self {
        Self {
            clock,
            peak: HashMap::new(),
            runs: HashMap::new(),
            dirty: false,
        }
    }

    pub fn observe(&mut self, key: &str, metric: &str, value: Option<f64>, tick: u64) {
        let Some(val) = value.filter(|v| v.is_finite() && *v > 0.0) else {
            return;
        };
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
        self.peak
            .entry(slot)
            .and_modify(|entry| {
                entry.value = entry.decayed(now).max(held);
                entry.updated_at = now;
                entry.count += 1;
            })
            .or_insert(PeakEntry {
                value: held,
                updated_at: now,
                count: 1,
            });
        self.dirty = true;
    }

    pub fn get(&self, key: &str, metric: &str, seed: Option<f64>) -> Option<f64> {
        let entry = self.peak.get(&(key.to_string(), metric.to_string()))?;
        if entry.count < LEARN_N as u64 {
            return seed;
        }
        Some(entry.decayed((self.clock)()))
    }

    pub fn dump_peaks(&self) -> Map<String, Value> {
        self.peak
            .iter()
            .map(|((k, m), e)| {
                (
                    format!("{k}|{m}"),
                    json!([e.value, e.updated_at, e.count]),
                )
            })
            .collect()
    }

    pub fn load_peaks(&mut self, raw: &Value) {
        let finite = |v: &Value| v.as_f64().filter(|x| x.is_finite());
        for (name, entry) in raw.as_object().into_iter().flatten() {
            let Some((key, metric)) = name
                .rsplit_once('|')
                .filter(|(k, m)| !k.is_empty() && !m.is_empty())
            else {
                continue;
            };
            let Some([value, updated_at, count]) = entry.as_array().map(Vec::as_slice) else {
                continue;
            };
            let (Some(value), Some(updated_at), Some(count)) = (
                finite(value).filter(|x| *x > 0.0),
                finite(updated_at),
                finite(count).filter(|x| *x >= 0.0),
            ) else {
                continue;
            };
            self.peak.insert(
                (key.to_string(), metric.to_string()),
                PeakEntry {
                    value,
                    updated_at,
                    count: count as u64,
                },
            );
        }
    }
}

/// Values one source last reported for a node, before freshness and busy rules apply.
#[derive(Debug, Clone)]
struct Reading {
    node: Node,
    seen: f64,
    mem_gb: Option<f64>,
    busy: bool,
    dec_last_age: Option<f64>,
    pre_last_age: Option<f64>,
}

impl Reading {
    fn from_sampler(name: &str, seen: f64, m: NodeMetrics) -> Self {
        let rate = |v| clamp_finite(v, 0.0, 1e9);
        let mut node = Node::new(name);
        node.gpu = clamp_finite(m.gpu_pct, 0.0, 100.0);
        node.dec = rate(m.decode_tps);
        node.pre = rate(m.prefill_tps);
        node.dec_last = rate(m.decode_last);
        node.pre_last = rate(m.prefill_last);
        node.mem_total_gb = rate(m.mem_total_gb);
        Self {
            node,
            seen,
            mem_gb: rate(m.mem_gb),
            busy: m.busy,
            dec_last_age: rate(m.decode_last_age),
            pre_last_age: rate(m.prefill_last_age),
        }
    }
}

/// Whether an agent serves requests itself or follows another node's rates (TP worker).
#[derive(Debug, Clone)]
enum AgentRole {
    Standalone,
    Worker { follows: Option<String> },
}

impl AgentRole {
    fn is_worker(&self) -> bool {
        matches!(self, Self::Worker { .. })
    }
}

#[derive(Debug, Clone)]
struct AgentReport {
    reading: Reading,
    role: AgentRole,
    /// True iff raw `latch` JSON explicitly reports free/idle with exact types and empty `jobs`.
    latch_idle_verified: bool,
}

/// Layout shown on the display: rotating, or fixed to one of [`LAYOUTS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LayoutSelection {
    Auto,
    Pinned(&'static str),
}

impl LayoutSelection {
    /// `"auto"` or the name of a known layout.
    fn parse(name: &str) -> Option<Self> {
        if name == "auto" {
            return Some(Self::Auto);
        }
        LAYOUTS.iter().find(|l| **l == name).map(|l| Self::Pinned(l))
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Pinned(name) => name,
        }
    }
}

/// Where a node's displayed reading came from, and when it was last observed.
#[derive(Debug, Clone, Copy)]
enum NodeSource {
    None,
    Agent { seen_at: f64 },
    Sampler { seen_at: f64 },
}

impl NodeSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Agent { .. } => "agent",
            Self::Sampler { .. } => "sampler",
        }
    }

    fn seen_at(self) -> Option<f64> {
        match self {
            Self::None => None,
            Self::Agent { seen_at } | Self::Sampler { seen_at } => Some(seen_at),
        }
    }
}

fn trunc_str(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    let mut out: String = trimmed.chars().take(max_chars).collect();
    if out.len() < trimmed.len() {
        out.push('…');
    }
    out
}

/// The value under the first of `keys` present in `obj` (agents send snake or camel case).
fn field<'a>(obj: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().find_map(|k| obj.get(*k))
}

fn text_field(obj: &Map<String, Value>, keys: &[&str], max_chars: usize) -> Option<String> {
    field(obj, keys)
        .and_then(Value::as_str)
        .map(|s| trunc_str(s, max_chars))
        .filter(|s| !s.is_empty())
}

fn bool_field(obj: &Map<String, Value>, keys: &[&str]) -> Option<bool> {
    field(obj, keys).and_then(Value::as_bool)
}

fn u32_field(obj: &Map<String, Value>, keys: &[&str]) -> Option<u32> {
    field(obj, keys)
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
}

fn parse_latch_job(item: &Value) -> Option<LatchJob> {
    let j = item.as_object()?;
    Some(LatchJob {
        name: text_field(j, &["name"], 120)?,
        state: text_field(j, &["state"], 32).unwrap_or_else(|| "running".to_string()),
        classification: text_field(j, &["classification"], 32),
        pid: u32_field(j, &["pid"]),
        elapsed_s: field(j, &["elapsed_s", "elapsedSeconds"])
            .and_then(Value::as_f64)
            .filter(|x| (0.0..=1e9).contains(x)),
        owner: text_field(j, &["owner", "who"], 80),
        gpu: bool_field(j, &["gpu"]),
        cpu_cores: u32_field(j, &["cpu_cores", "cpuCores"]),
        memory_mib: field(j, &["memory_mib", "memoryMiB"]).and_then(Value::as_u64),
        mode: text_field(j, &["mode"], 32),
        blocked_by: text_field(j, &["blocked_by", "blockedBy"], 120),
    })
}

fn is_latch_idle_strict(val: Option<&Value>) -> bool {
    let Some(obj) = val.and_then(Value::as_object) else { return false };
    let get = |a, b| obj.get(a).or_else(|| obj.get(b));
    get("process_latch", "processLatch").and_then(Value::as_str).is_some_and(|s| s.trim() == "free")
        && get("isolated", "isolatedTaskRunning").and_then(Value::as_bool) == Some(false)
        && get("gpu_reserved", "gpuReserved").and_then(Value::as_bool) == Some(false)
        && obj.get("jobs").and_then(Value::as_array).is_some_and(Vec::is_empty)
}

fn parse_latch_status(val: Option<&Value>) -> Option<LatchStatus> {
    let obj = val?.as_object()?;
    let jobs = obj.get("jobs").and_then(Value::as_array);
    Some(LatchStatus {
        process_latch: text_field(obj, &["process_latch", "processLatch"], 32),
        isolated: bool_field(obj, &["isolated", "isolatedTaskRunning"]).unwrap_or(false),
        gpu_reserved: bool_field(obj, &["gpu_reserved", "gpuReserved"]).unwrap_or(false),
        jobs: jobs
            .into_iter()
            .flatten()
            .take(8)
            .filter_map(parse_latch_job)
            .collect(),
    })
}

fn parse_rdma_ports(val: Option<&Value>) -> Option<BTreeMap<String, String>> {
    let out: BTreeMap<String, String> = val?
        .as_object()?
        .iter()
        .take(64)
        .filter_map(|(dev, state)| {
            let dev = dev.trim();
            let state = state.as_str()?.trim().to_ascii_lowercase();
            let ok = (1..=64).contains(&dev.len()) && (1..=32).contains(&state.len());
            ok.then(|| (dev.to_string(), state))
        })
        .collect();
    (!out.is_empty()).then_some(out)
}

/// 5-minute rolling sample window for cluster load averages (300 ticks at 1 Hz).
pub const LOAD_5M_SAMPLES: usize = 300;
const LOAD_5M_WINDOW_S: f64 = LOAD_5M_SAMPLES as f64;

#[derive(Debug, Clone, Copy)]
struct LoadSample {
    ts: f64,
    gpu: Option<f64>,
    cpu: Option<f64>,
}

/// Cluster display state machine supporting agent reports and backend sampler fallback.
pub struct Board {
    pub names: Vec<String>,
    clock: Clock,
    pub ttl_s: f64,
    pub rotate_s: f64,
    reports: HashMap<String, AgentReport>,
    sampler_reports: HashMap<String, Reading>,
    hist: HashMap<String, VecDeque<(f64, f64, f64)>>,
    load_hist: HashMap<String, VecDeque<LoadSample>>,
    pinned: LayoutSelection,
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
        let pinned = LayoutSelection::parse(pinned)
            .ok_or_else(|| format!("unknown display layout: {:?}", pinned))?;
        let hist = names
            .iter()
            .map(|n| (n.clone(), VecDeque::with_capacity(HIST)))
            .collect();
        let load_hist = names
            .iter()
            .map(|n| (n.clone(), VecDeque::with_capacity(LOAD_5M_SAMPLES)))
            .collect();
        let rotation = rotation
            .filter(|r| !r.is_empty())
            .unwrap_or_else(|| LAYOUTS.iter().map(|s| (*s).to_string()).collect());
        let started = (clock)();
        let peaks = peaks.unwrap_or_else(|| Peaks::new(Arc::clone(&clock)));
        Ok(Self {
            names,
            clock,
            ttl_s,
            rotate_s,
            reports: HashMap::new(),
            sampler_reports: HashMap::new(),
            hist,
            load_hist,
            pinned,
            rotation,
            started,
            peaks,
            ticks: 0,
        })
    }

    pub fn ingest(&mut self, body: &Value) -> Result<(), String> {
        let known = |name: &&str| self.names.iter().any(|n| n == name);
        let Some(name) = body.get("node").and_then(Value::as_str).filter(known) else {
            return Err("unknown node".to_string());
        };
        let rate = |key| number(body.get(key), 0.0, 1e9);
        let float = |key| body.get(key).and_then(Value::as_f64);
        let cores = |key| {
            body.get(key)
                .and_then(Value::as_u64)
                .and_then(|n| u32::try_from(n).ok())
                .filter(|&n| n > 0)
        };

        let mut node = Node::new(name);
        node.gpu = number(body.get("gpu"), 0.0, 100.0);
        node.dec = rate("dec");
        node.pre = rate("pre");
        node.dec_last = rate("dec_last");
        node.pre_last = rate("pre_last");
        node.mem_total_gb = rate("mem_total_gb");
        node.temp = float("temp").filter(|t| (10.0..=130.0).contains(t));
        node.watts = float("watts").filter(|w| *w > 0.0 && *w <= 1000.0);
        node.cpu = float("cpu").filter(|c| (0.0..=100.0).contains(c));
        node.load_5m = number(body.get("load_5m"), 0.0, 10_000.0);
        node.chip = body
            .get("chip")
            .and_then(Value::as_str)
            .and_then(crate::hw::normalize_chip_name);
        node.cpu_cores = cores("cpu_cores");
        node.gpu_cores = cores("gpu_cores");
        node.latch = parse_latch_status(body.get("latch"));
        node.rdma_ports = parse_rdma_ports(body.get("rdma_ports"));

        let latch_idle_verified = is_latch_idle_strict(body.get("latch"));
        let report = AgentReport {
            reading: Reading {
                node,
                seen: (self.clock)(),
                mem_gb: rate("mem_gb"),
                busy: rate("running").is_some_and(|r| r > 0.0),
                dec_last_age: rate("dec_last_age"),
                pre_last_age: rate("pre_last_age"),
            },
            role: if body.get("worker").and_then(Value::as_bool) == Some(true) {
                AgentRole::Worker {
                    follows: body
                        .get("follows")
                        .and_then(Value::as_str)
                        .filter(known)
                        .map(str::to_string),
                }
            } else {
                AgentRole::Standalone
            },
            latch_idle_verified,
        };
        self.reports.insert(name.to_string(), report);
        Ok(())
    }

    /// Fail-closed: true if Latch is busy, missing, stale, or malformed.
    pub fn is_node_latch_busy(&self, name: &str) -> bool {
        let now = (self.clock)();
        self.reports.get(name).is_none_or(|r| {
            !r.latch_idle_verified || now - r.reading.seen > self.ttl_s.max(30.0)
        })
    }

    pub fn apply_sampler_updates(&mut self, updates: Vec<(String, f64, NodeMetrics)>) {
        for (name, ts, metrics) in updates {
            let reading = Reading::from_sampler(&name, ts, metrics);
            self.sampler_reports.insert(name, reading);
        }
    }

    pub fn nodes(&self) -> Vec<Node> {
        self.nodes_snapshot().views
    }

    /// Atomically snapshot node views, active sources, and observation timestamps from the same state.
    pub fn nodes_snapshot(&self) -> NodesSnapshot {
        let now = (self.clock)();
        let mut views = Vec::with_capacity(self.names.len());
        let mut sources = HashMap::with_capacity(self.names.len());
        let mut seen_at = HashMap::with_capacity(self.names.len());
        for n in &self.names {
            let (view, source) = self.view_with_source(n, now);
            views.push(view);
            sources.insert(n.clone(), source.as_str());
            seen_at.insert(n.clone(), source.seen_at());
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
        let is_worker = |name: &str| self.reports.get(name).is_some_and(|r| r.role.is_worker());

        // Snapshot servers before mutating followers; keep each follower's own seen_at intact
        // and record the leader's observation timestamp separately in rates_seen_at.
        let snapshot: Vec<Node> = views.to_vec();
        let busiest = snapshot
            .iter()
            .filter(|s| s.fresh() && !is_worker(&s.name))
            .reduce(|best, s| {
                if s.activity() > best.activity() {
                    s
                } else {
                    best
                }
            });

        for v in views.iter_mut() {
            if !is_worker(&v.name) || !v.fresh() {
                continue;
            }
            let named = match self.reports.get(&v.name).map(|r| &r.role) {
                Some(AgentRole::Worker { follows }) => follows.as_deref(),
                _ => None,
            };
            let lead = match named {
                Some(target) => snapshot.iter().find(|s| s.name == target),
                None => busiest,
            };
            let Some(lead) = lead.filter(|l| l.fresh() && !is_worker(&l.name)) else {
                continue;
            };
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

    /// Render one source's reading: stale past the TTL, else with memory %, busy state, and
    /// only those last-rates younger than [`LAST_S`].
    fn view(&self, reading: &Reading, now: f64) -> Node {
        let name = &reading.node.name;
        let age = (now - reading.seen).max(0.0) as i64;
        if (age as f64) > self.ttl_s {
            let mut node = Node::new(name.clone());
            node.hist = self.hist_vec(name);
            node.age = age;
            node.state = NodeState::Stale;
            return node;
        }
        let mut node = reading.node.clone();
        node.hist = self.hist_vec(name);
        node.age = age;
        node.mem_total_gb = node.mem_total_gb.filter(|v| *v > 0.0);
        node.mem = reading
            .mem_gb
            .zip(node.mem_total_gb)
            .map(|(used, total)| (100.0 * used / total).min(100.0));
        let busy = reading.busy
            || node.dec.unwrap_or(0.0) > BUSY_TPS
            || node.pre.unwrap_or(0.0) > BUSY_TPS;
        node.state = if busy { NodeState::Live } else { NodeState::Idle };
        let elapsed = now - reading.seen;
        let recent = |age: Option<f64>| age.is_some_and(|a| a + elapsed <= LAST_S);
        node.dec_last = node.dec_last.filter(|_| recent(reading.dec_last_age));
        node.pre_last = node.pre_last.filter(|_| recent(reading.pre_last_age));
        node
    }

    fn view_with_source(&self, name: &str, now: f64) -> (Node, NodeSource) {
        let sampled = self.sampler_reports.get(name);
        let from_sampler = |r: &Reading| (self.view(r, now), NodeSource::Sampler { seen_at: r.seen });
        let Some(agent) = self.reports.get(name).map(|r| &r.reading) else {
            return sampled.map(from_sampler).unwrap_or_else(|| {
                let mut node = Node::new(name);
                node.hist = self.hist_vec(name);
                (node, NodeSource::None)
            });
        };
        let agent_view = self.view(agent, now);
        if !agent_view.fresh() {
            if let Some(sampled) = sampled {
                let fallback = from_sampler(sampled);
                if fallback.0.fresh() || sampled.seen > agent.seen {
                    return fallback;
                }
            }
        }
        (agent_view, NodeSource::Agent { seen_at: agent.seen })
    }

    pub fn tick(&mut self) -> Vec<Node> {
        self.ticks += 1;
        let now = (self.clock)();
        let views = self.nodes();
        for n in &views {
            if let Some(lq) = self.load_hist.get_mut(&n.name) {
                while lq.front().is_some_and(|s| now - s.ts > LOAD_5M_WINDOW_S || s.ts > now) {
                    lq.pop_front();
                }
            }
            if n.fresh() {
                if let Some(q) = self.hist.get_mut(&n.name) {
                    if q.len() == HIST {
                        q.pop_front();
                    }
                    q.push_back((n.dec.unwrap_or(0.0), n.gpu.unwrap_or(0.0), n.pre.unwrap_or(0.0)));
                }
                if let Some(lq) = self.load_hist.get_mut(&n.name) {
                    if lq.len() == LOAD_5M_SAMPLES {
                        lq.pop_front();
                    }
                    lq.push_back(LoadSample {
                        ts: now,
                        gpu: n.gpu,
                        cpu: n.cpu,
                    });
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

    /// 5-minute rolling cluster load summary across fresh nodes for `/stats.json` and `/router.json`.
    pub fn load_5m_summary(&self) -> Option<Value> {
        let round = crate::util::round_dp;
        let mean_of = |vals: &[f64]| -> Option<f64> {
            (!vals.is_empty()).then(|| vals.iter().sum::<f64>() / vals.len() as f64)
        };

        let now = (self.clock)();
        let snap = self.nodes_snapshot();
        let mut nodes_map = Map::new();
        let mut os_loads = Vec::new();
        let mut os_per_cores = Vec::new();
        let mut gpu_means = Vec::new();
        let mut cpu_means = Vec::new();

        for n in &snap.views {
            if !n.fresh() {
                continue;
            }
            let recent: Vec<LoadSample> = self
                .load_hist
                .get(&n.name)
                .into_iter()
                .flatten()
                .copied()
                .filter(|s| s.ts <= now && now - s.ts <= LOAD_5M_WINDOW_S)
                .collect();
            let seen_at = snap.seen_at.get(&n.name).copied().flatten();
            let has_newer_ingest = seen_at.is_some_and(|seen| {
                recent.last().is_none_or(|last| seen > last.ts)
            });

            let mut gpu_samples: Vec<f64> = recent.iter().filter_map(|s| s.gpu).collect();
            let mut cpu_samples: Vec<f64> = recent.iter().filter_map(|s| s.cpu).collect();
            let mut sample_count = recent.len();
            if has_newer_ingest && (n.gpu.is_some() || n.cpu.is_some()) {
                if let Some(g) = n.gpu {
                    gpu_samples.push(g);
                }
                if let Some(c) = n.cpu {
                    cpu_samples.push(c);
                }
                sample_count += 1;
            }

            let gpu_5m = mean_of(&gpu_samples);
            let cpu_5m = mean_of(&cpu_samples);
            let os_5m = n.load_5m;
            let os_per_core = os_5m.zip(n.cpu_cores.filter(|&c| c > 0)).map(|(l, c)| l / c as f64);

            if gpu_5m.is_none() && cpu_5m.is_none() && os_5m.is_none() {
                continue;
            }
            if let Some(v) = os_5m {
                os_loads.push(v);
            }
            if let Some(v) = os_per_core {
                os_per_cores.push(v);
            }
            if let Some(v) = gpu_5m {
                gpu_means.push(v);
            }
            if let Some(v) = cpu_5m {
                cpu_means.push(v);
            }
            nodes_map.insert(
                n.name.clone(),
                json!({
                    "os_load_5m": os_5m.map(|v| round(v, 2)),
                    "os_load_5m_per_core": os_per_core.map(|v| round(v, 3)),
                    "gpu_5m_pct": gpu_5m.map(|v| round(v, 1)),
                    "cpu_5m_pct": cpu_5m.map(|v| round(v, 1)),
                    "samples": sample_count.max(1),
                }),
            );
        }

        if nodes_map.is_empty() {
            return None;
        }
        let os_load_5m = mean_of(&os_loads).map(|v| round(v, 2));
        let os_load_5m_per_core = mean_of(&os_per_cores).map(|v| round(v, 3));
        let gpu_5m_pct = mean_of(&gpu_means).map(|v| round(v, 1));
        let cpu_5m_pct = mean_of(&cpu_means).map(|v| round(v, 1));
        let load_ratio = match (os_load_5m_per_core, gpu_5m_pct.map(|g| g / 100.0)) {
            (Some(a), Some(b)) => Some(round(a.max(b), 3)),
            (Some(a), None) => Some(round(a, 3)),
            (None, Some(b)) => Some(round(b, 3)),
            (None, None) => cpu_5m_pct.map(|c| round(c / 100.0, 3)),
        };

        Some(json!({
            "window_s": LOAD_5M_SAMPLES,
            "os_load_5m": os_load_5m,
            "os_load_5m_per_core": os_load_5m_per_core,
            "gpu_5m_pct": gpu_5m_pct,
            "cpu_5m_pct": cpu_5m_pct,
            "load_ratio": load_ratio,
            "nodes": nodes_map,
        }))
    }

    pub fn layout(&self, now: Option<f64>) -> String {
        if let LayoutSelection::Pinned(name) = self.pinned {
            return name.to_string();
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

    /// The pinned layout name, or `"auto"` while rotating.
    pub fn pinned(&self) -> &'static str {
        self.pinned.as_str()
    }

    pub fn pin(&mut self, name: &str) -> bool {
        let Some(selection) = LayoutSelection::parse(name) else {
            return false;
        };
        self.pinned = selection;
        true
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

/// Whether `s` is only ASCII digits, `min..=max` of them.
fn digits(s: &str, min: usize, max: usize) -> bool {
    (min..=max).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit())
}

fn parse_hhmm(s: &str) -> Option<u32> {
    let (h, m) = s.split_once(':')?;
    if !digits(h, 1, 2) || !digits(m, 2, 2) {
        return None;
    }
    let (h, m): (u32, u32) = (h.parse().ok()?, m.parse().ok()?);
    (h <= 23 && m <= 59).then_some(h * 60 + m)
}

fn parse_level(s: &str) -> Option<f64> {
    let (int, frac) = s
        .split_once('.')
        .map_or((s, None), |(int, frac)| (int, Some(frac)));
    if !digits(int, 1, 1) || frac.is_some_and(|f| !digits(f, 1, usize::MAX)) {
        return None;
    }
    s.parse::<f64>().ok().filter(|level| level.is_finite())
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
        let clock = |s| {
            parse_hhmm(s)
                .ok_or_else(|| format!("dim spec {spec:?} has invalid or out-of-range clock time"))
        };
        let (start, end) = (clock(start_s)?, clock(end_s)?);

        let (level_s, floor_s) = rest
            .split_once(':')
            .map_or((rest, None), |(l, f)| (l, Some(f)));
        let level = parse_level(level_s).ok_or_else(err_fmt)?;
        let floor: u8 = match floor_s {
            None => NIGHT_FLOOR,
            Some(fs) => {
                if !digits(fs, 1, 3) {
                    return Err(err_fmt());
                }
                let parsed: u16 = fs.parse().map_err(|_| err_fmt())?;
                u8::try_from(parsed).map_err(|_| format!("dim floor {parsed} must be 0 to 255"))?
            }
        };

        if start == end {
            return Err(format!(
                "dim spec {:?} starts and ends at the same minute",
                spec
            ));
        }
        if level <= 0.0 || level > 1.0 {
            return Err(format!("dim level {level} must be above 0 and at most 1"));
        }

        let tz_name = if tz.is_empty() { "UTC" } else { tz };
        let parsed_tz =
            TimeZone::get(tz_name).map_err(|_| format!("unknown time zone {:?}", tz))?;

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
        let mut p = Peaks::new(Arc::clone(&clk));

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
        let mut p2 = Peaks::new(Arc::clone(&clk));
        p2.load_peaks(&dumped);
        let loaded = p2.get("studio1/1", "dec", None).unwrap();
        assert!((loaded - 60.0).abs() < 1e-2);

        let mut p3 = Peaks::new(clk);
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

    #[test]
    fn latch_busy_fails_closed_on_missing_stale_null_and_active() {
        let now = Arc::new(std::sync::Mutex::new(1000.0_f64));
        let clk_now = Arc::clone(&now);
        let clk: Clock = Arc::new(move || *clk_now.lock().unwrap());
        let mut board = Board::new(vec!["studio2".into()], "rows", None, clk, None, 10.0, 15.0).unwrap();
        let free = json!({"isolated": false, "gpu_reserved": false, "process_latch": "free", "jobs": []});

        assert!(board.is_node_latch_busy("studio2"));
        board.ingest(&json!({"node": "studio2", "gpu": 1.0})).unwrap();
        assert!(board.is_node_latch_busy("studio2"));
        board.ingest(&json!({"node": "studio2", "latch": free})).unwrap();
        assert!(!board.is_node_latch_busy("studio2"));

        for busy in [
            json!({"isolated": true, "gpu_reserved": false, "process_latch": "free", "jobs": []}),
            json!({"isolated": false, "gpu_reserved": true, "process_latch": "free", "jobs": []}),
            json!({"isolated": false, "gpu_reserved": false, "process_latch": "held", "jobs": []}),
            json!({"isolated": false, "gpu_reserved": false, "process_latch": null, "jobs": []}),
            json!({"process_latch": "free"}),
            json!({"isolated": "yes", "gpu_reserved": 1, "process_latch": "free", "jobs": []}),
            json!({"isolated": false, "gpu_reserved": false, "process_latch": "free", "jobs": [{"pid": 123}]}),
            json!({"isolated": false, "gpu_reserved": false, "process_latch": "free", "jobs": [{"name": "j1", "owner": "x", "state": "running"}]}),
        ] {
            board.ingest(&json!({"node": "studio2", "latch": busy})).unwrap();
            assert!(board.is_node_latch_busy("studio2"), "expected busy for {busy}");
        }

        board.ingest(&json!({"node": "studio2", "latch": free})).unwrap();
        assert!(!board.is_node_latch_busy("studio2"));
        *now.lock().unwrap() = 1031.0;
        assert!(board.is_node_latch_busy("studio2"));
    }

    #[test]
    fn load_5m_summary_aggregates_os_load_gpu_cpu_and_ignores_stale_nodes() {
        let now = Arc::new(std::sync::Mutex::new(1000.0_f64));
        let clk_now = Arc::clone(&now);
        let clk: Clock = Arc::new(move || *clk_now.lock().unwrap());
        let mut board = Board::new(
            vec!["studio1".into(), "studio2".into()],
            "rows",
            None,
            clk,
            None,
            10.0,
            15.0,
        )
        .unwrap();

        assert!(board.load_5m_summary().is_none());

        board
            .ingest(&json!({
                "node": "studio1",
                "gpu": 40.0,
                "cpu": 20.0,
                "cpu_cores": 32,
                "load_5m": 8.0
            }))
            .unwrap();
        board.tick();
        board
            .ingest(&json!({
                "node": "studio1",
                "gpu": 60.0,
                "cpu": 30.0,
                "cpu_cores": 32,
                "load_5m": 8.0
            }))
            .unwrap();
        board.tick();

        let summary = board.load_5m_summary().expect("load_5m summary");
        assert_eq!(summary["window_s"], 300);
        assert_eq!(summary["os_load_5m"], 8.0);
        assert_eq!(summary["os_load_5m_per_core"], 0.25);
        assert_eq!(summary["gpu_5m_pct"], 50.0);
        assert_eq!(summary["cpu_5m_pct"], 25.0);
        assert_eq!(summary["load_ratio"], 0.5);
        assert_eq!(summary["nodes"]["studio1"]["samples"], 2);
        assert!(summary["nodes"].get("studio2").is_none());

        // Stale node excluded from live summary
        *now.lock().unwrap() = 1020.0;
        assert!(board.load_5m_summary().is_none());

        // Regression: samples older than 300s must not reappear after downtime
        for t in 0..300 {
            *now.lock().unwrap() = 2000.0 + t as f64;
            board
                .ingest(&json!({"node": "studio1", "gpu": 100.0, "cpu": 100.0}))
                .unwrap();
            board.tick();
        }
        // Go silent for 600s, then report 0%
        *now.lock().unwrap() = 2900.0;
        assert!(board.load_5m_summary().is_none());
        board
            .ingest(&json!({"node": "studio1", "gpu": 0.0, "cpu": 0.0}))
            .unwrap();
        let pre_tick = board.load_5m_summary().expect("fresh pre-tick summary");
        assert_eq!(pre_tick["gpu_5m_pct"], 0.0);
        assert_eq!(pre_tick["cpu_5m_pct"], 0.0);
        assert_eq!(pre_tick["load_ratio"], 0.0);
        assert_eq!(pre_tick["nodes"]["studio1"]["samples"], 1);

        board.tick();
        let post_tick = board.load_5m_summary().expect("fresh post-tick summary");
        assert_eq!(post_tick["gpu_5m_pct"], 0.0);
        assert_eq!(post_tick["cpu_5m_pct"], 0.0);
        assert_eq!(post_tick["load_ratio"], 0.0);
        assert_eq!(post_tick["nodes"]["studio1"]["samples"], 1);
    }
}
