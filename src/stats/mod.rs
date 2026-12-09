//! Persistent SQLite stats store for trailing 5m..365d/lifetime token, cache, latency,
//! model, swarm/session, and electricity (Wh/kWh) analytics.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension, ToSql};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::types::unix_now_s;
use crate::util::emit_structured_log;

const POWER_FLUSH_INTERVAL_S: f64 = 15.0;
const POWER_MAX_TICK_DT_S: f64 = 5.0;
const POWER_LAST_WATTS_FRESH_S: f64 = 15.0;
const DB_CHANNEL_CAP: usize = 2048;
const MAX_PENDING_REQS: usize = 2048;
const MAX_PENDING_POWER_BUCKETS: usize = 4096;
const SHUTDOWN_FLUSH_ATTEMPTS: usize = 5;

/// Supported trailing windows for `/stats/history.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatsWindow {
    M5,
    M15,
    H1,
    H8,
    D1,
    D7,
    D30,
    D90,
    D365,
    Lifetime,
}

impl StatsWindow {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "5m" => Some(Self::M5),
            "15m" => Some(Self::M15),
            "1h" => Some(Self::H1),
            "8h" => Some(Self::H8),
            "1d" => Some(Self::D1),
            "7d" => Some(Self::D7),
            "30d" => Some(Self::D30),
            "90d" => Some(Self::D90),
            "365d" => Some(Self::D365),
            "lifetime" | "all" => Some(Self::Lifetime),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::M5 => "5m",
            Self::M15 => "15m",
            Self::H1 => "1h",
            Self::H8 => "8h",
            Self::D1 => "1d",
            Self::D7 => "7d",
            Self::D30 => "30d",
            Self::D90 => "90d",
            Self::D365 => "365d",
            Self::Lifetime => "lifetime",
        }
    }

    pub fn duration_s(self) -> Option<f64> {
        match self {
            Self::M5 => Some(300.0),
            Self::M15 => Some(900.0),
            Self::H1 => Some(3600.0),
            Self::H8 => Some(28_800.0),
            Self::D1 => Some(86_400.0),
            Self::D7 => Some(604_800.0),
            Self::D30 => Some(2_592_000.0),
            Self::D90 => Some(7_776_000.0),
            Self::D365 => Some(31_536_000.0),
            Self::Lifetime => None,
        }
    }

    pub fn bucket_s(self, span_s: f64) -> i64 {
        match self {
            Self::M5 => 10,
            Self::M15 => 30,
            Self::H1 => 60,
            Self::H8 => 600,
            Self::D1 => 1800,
            Self::D7 => 7200,
            Self::D30 => 43_200,
            Self::D90 => 86_400,
            Self::D365 => 604_800,
            Self::Lifetime => {
                if span_s <= 2.0 * 86_400.0 {
                    3600
                } else if span_s <= 14.0 * 86_400.0 {
                    21_600
                } else if span_s <= 120.0 * 86_400.0 {
                    86_400
                } else if span_s <= 730.0 * 86_400.0 {
                    604_800
                } else {
                    2_592_000
                }
            }
        }
    }
}

/// Filters for `/stats/history.json`.
#[derive(Debug, Clone)]
pub struct HistoryQuery {
    pub window: StatsWindow,
    pub model: Option<String>,
    pub model_missing: bool,
    pub swarm: Option<String>,
    pub member: Option<String>,
    pub member_missing: bool,
    pub session: Option<String>,
    pub now: f64,
}

/// One finished request row persisted in SQLite.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestStatsRow {
    pub id: String,
    pub ts_start: f64,
    pub ts_end: f64,
    pub method: String,
    pub path: String,
    pub model: Option<String>,
    pub swarm: Option<String>,
    pub member: Option<String>,
    pub session_id: Option<String>,
    pub sticky_key: Option<String>,
    pub ua: Option<String>,
    pub group_name: Option<String>,
    pub mode: Option<String>,
    pub status: Option<i64>,
    pub is_error: bool,
    pub prompt_tokens: Option<u64>,
    pub cached_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub ttfb_ms: Option<f64>,
    pub ttft_ms: Option<f64>,
    pub dur_ms: Option<f64>,
    pub total_ms: Option<f64>,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub active_wh: Option<f64>,
    #[serde(default)]
    pub prompt_tokens_incomplete: bool,
    #[serde(default)]
    pub from_backfill: bool,
}

/// One live per-node power reading fed at ~1 Hz from `DisplayService`.
#[derive(Debug, Clone)]
pub struct NodePowerSample {
    pub node: String,
    pub watts: f64,
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PowerMinuteDelta {
    minute_ts: i64,
    node: String,
    watts_ws: f64,
    measured_s: f64,
    active_wh: f64,
    idle_wh: f64,
    total_wh: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CoverageMinuteDelta {
    minute_ts: i64,
    measured_s: f64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum SpoolRecord {
    Request(Box<RequestStatsRow>),
    Power(PowerMinuteDelta),
    Coverage(CoverageMinuteDelta),
}

#[derive(Debug, Clone)]
struct InflightEnergy {
    nodes: Vec<String>,
    wh: f64,
    has_power: bool,
}

#[derive(Debug, Default)]
struct LivePowerState {
    last_power_tick_ts: HashMap<String, f64>,
    last_cluster_tick_ts: Option<f64>,
    last_attr_ts: HashMap<String, f64>,
    last_watts: HashMap<String, (f64, f64)>,
    active_dt_since_tick: HashMap<String, f64>,
    inflight: HashMap<String, InflightEnergy>,
    pending_minutes: HashMap<(i64, String), PowerMinuteDelta>,
    pending_coverage: HashMap<i64, f64>,
    last_flush_ts: f64,
}

enum DbMsg {
    InsertRequest(Box<RequestStatsRow>),
    UpsertPower(Vec<PowerMinuteDelta>, Vec<CoverageMinuteDelta>),
    BackfillJsonl(PathBuf),
    Query(Box<PendingQuery>),
}

struct PendingQuery {
    query: HistoryQuery,
    electricity_usd_per_kwh: f64,
    reply: mpsc::SyncSender<Result<Value, String>>,
}

struct SpoolState {
    path: Option<PathBuf>,
    lock: Mutex<()>,
    has_pending: AtomicBool,
}

impl SpoolState {
    fn new(db_path: Option<&Path>) -> Arc<Self> {
        let path = db_path.map(spool_path_for);
        let has_pending = path
            .as_ref()
            .map(|p| p.exists() || replaying_path_for(p).exists())
            .unwrap_or(false);
        Arc::new(Self {
            path,
            lock: Mutex::new(()),
            has_pending: AtomicBool::new(has_pending),
        })
    }

    fn persist_records(&self, records: &[SpoolRecord]) -> Result<(), String> {
        if records.is_empty() {
            return Ok(());
        }
        let Some(ref path) = self.path else {
            return Err("in-memory stats db has no spool file".to_string());
        };
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| format!("open spool {}: {e}", path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        for rec in records {
            let line = serde_json::to_string(rec)
                .map_err(|e| format!("serialize spool record: {e}"))?;
            f.write_all(line.as_bytes())
                .and_then(|_| f.write_all(b"\n"))
                .map_err(|e| format!("write spool {}: {e}", path.display()))?;
        }
        f.flush()
            .and_then(|_| f.sync_data())
            .map_err(|e| format!("sync spool {}: {e}", path.display()))?;
        self.has_pending.store(true, Ordering::Release);
        Ok(())
    }
}

fn cleanup_replayed_spool(path: &Path) {
    let _ = std::fs::remove_file(path);
}

fn spool_path_for(db_path: &Path) -> PathBuf {
    let mut os = OsString::from(db_path.as_os_str());
    os.push(".spool.jsonl");
    PathBuf::from(os)
}

fn replaying_path_for(spool_path: &Path) -> PathBuf {
    let mut os = OsString::from(spool_path.as_os_str());
    os.push(".replaying");
    PathBuf::from(os)
}

/// Thread-safe, non-blocking SQLite stats store backed by a dedicated writer/reader actor thread.
pub struct StatsStore {
    tx: Mutex<Option<SyncSender<DbMsg>>>,
    live: Mutex<LivePowerState>,
    worker: Mutex<Option<JoinHandle<Result<(), String>>>>,
    electricity_usd_per_kwh: f64,
    write_errors: Arc<AtomicU64>,
    dropped_writes: Arc<AtomicU64>,
    spool: Arc<SpoolState>,
    db_path: Option<PathBuf>,
}

impl std::fmt::Debug for StatsStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatsStore")
            .field("db_path", &self.db_path)
            .field("electricity_usd_per_kwh", &self.electricity_usd_per_kwh)
            .field("write_errors", &self.write_errors.load(Ordering::Relaxed))
            .field("dropped_writes", &self.dropped_writes.load(Ordering::Relaxed))
            .finish()
    }
}

impl StatsStore {
    /// Open (or create) a SQLite stats database at `path` (or `:memory:` when `None`).
    pub fn open(path: Option<&Path>, electricity_usd_per_kwh: f64) -> Result<Arc<Self>, String> {
        let conn = open_and_init_db(path)?;
        let db_path = path.map(PathBuf::from);
        let write_errors = Arc::new(AtomicU64::new(0));
        let dropped_writes = Arc::new(AtomicU64::new(0));
        let spool = SpoolState::new(path);
        let we_c = Arc::clone(&write_errors);
        let dw_c = Arc::clone(&dropped_writes);
        let sp_c = Arc::clone(&spool);
        let (tx, rx) = mpsc::sync_channel::<DbMsg>(DB_CHANNEL_CAP);
        let handle = thread::Builder::new()
            .name("mlx-router-stats-db".to_string())
            .spawn(move || run_db_actor(conn, rx, we_c, dw_c, sp_c))
            .map_err(|e| format!("failed spawning stats db thread: {e}"))?;

        Ok(Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            live: Mutex::new(LivePowerState::default()),
            worker: Mutex::new(Some(handle)),
            electricity_usd_per_kwh,
            write_errors,
            dropped_writes,
            spool,
            db_path,
        }))
    }

    fn send_msg(&self, msg: DbMsg) -> Result<(), TrySendError<DbMsg>> {
        let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        match guard.as_ref() {
            Some(tx) => {
                if self.db_path.is_none() {
                    // In-memory DB has no disk spool: apply backpressure via bounded sync_channel
                    // so writes are never discarded while keeping memory strictly bounded.
                    tx.send(msg).map_err(|e| TrySendError::Disconnected(e.0))
                } else {
                    tx.try_send(msg)
                }
            }
            None => Err(TrySendError::Disconnected(msg)),
        }
    }

    fn persist_backpressure_records(&self, records: Vec<SpoolRecord>, context: &str) {
        let total = records.len();
        if total == 0 {
            return;
        }
        if let Err(err) = self.spool.persist_records(&records) {
            self.write_errors.fetch_add(1, Ordering::Relaxed);
            self.dropped_writes.fetch_add(total as u64, Ordering::Relaxed);
            emit_structured_log(&json!({
                "event": "stats_db_write_dropped",
                "context": context,
                "dropped": total,
                "error": err,
            }));
        }
    }

    pub fn db_path(&self) -> Option<&Path> {
        self.db_path.as_deref()
    }

    pub fn electricity_usd_per_kwh(&self) -> f64 {
        self.electricity_usd_per_kwh
    }

    /// Schedule idempotent catch-up backfill from a `request_log` JSONL file (and `.1`).
    pub fn schedule_backfill(&self, jsonl_path: &Path) {
        let _ = self.send_msg(DbMsg::BackfillJsonl(jsonl_path.to_path_buf()));
    }

    /// Register an active routed request so event-time power settlement attributes exact active Wh to it.
    pub fn begin_request(&self, rid: &str, nodes: Vec<String>, now: f64) {
        let dedup = dedup_nodes(nodes);
        if dedup.is_empty() || !now.is_finite() {
            return;
        }
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        for node in &dedup {
            settle_node_attribution(&mut live, node, now, None);
        }
        live.inflight.insert(
            rid.to_string(),
            InflightEnergy {
                nodes: dedup,
                wh: 0.0,
                has_power: false,
            },
        );
    }

    /// Update the set of cluster nodes serving an active request (e.g., on retry to another backend).
    pub fn update_request_nodes(&self, rid: &str, nodes: Vec<String>, now: f64) {
        if !now.is_finite() {
            return;
        }
        let dedup = dedup_nodes(nodes);
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        let old_nodes: Vec<String> = live
            .inflight
            .get(rid)
            .map(|e| e.nodes.clone())
            .unwrap_or_default();
        let mut to_settle = old_nodes;
        to_settle.extend(dedup.iter().cloned());
        for node in dedup_nodes(to_settle) {
            settle_node_attribution(&mut live, &node, now, None);
        }
        if let Some(entry) = live.inflight.get_mut(rid) {
            entry.nodes = dedup;
        } else if !dedup.is_empty() {
            live.inflight.insert(
                rid.to_string(),
                InflightEnergy {
                    nodes: dedup,
                    wh: 0.0,
                    has_power: false,
                },
            );
        }
    }

    /// Remove an aborted/unlogged request from in-flight power tracking after settling its nodes.
    pub fn cancel_request(&self, rid: &str) {
        let now = unix_now_s();
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        let nodes = live
            .inflight
            .get(rid)
            .map(|e| e.nodes.clone())
            .unwrap_or_default();
        for node in &nodes {
            settle_node_attribution(&mut live, node, now, None);
        }
        live.inflight.remove(rid);
    }

    /// Finalize an in-flight request, settling all serving nodes at `now` before removing `rid`,
    /// so concurrent peers never double-count the shared sub-interval.
    pub fn finish_request_energy(&self, rid: &str, now: f64) -> Option<f64> {
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        let nodes = live.inflight.get(rid)?.nodes.clone();
        if now.is_finite() {
            for node in &nodes {
                settle_node_attribution(&mut live, node, now, None);
            }
        }
        let entry = live.inflight.remove(rid)?;
        if entry.has_power {
            Some(entry.wh)
        } else {
            None
        }
    }

    /// Feed a 1 Hz batch of per-node power samples from `DisplayService`.
    pub fn record_power_tick(&self, now: f64, samples: &[NodePowerSample]) {
        if samples.is_empty() || !now.is_finite() {
            return;
        }
        let (to_flush, cov_flush): (Vec<PowerMinuteDelta>, Vec<CoverageMinuteDelta>) = {
            let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
            let cur_minute = (now.floor() as i64).div_euclid(60) * 60;
            let mut any_valid_sample = false;

            for sample in samples {
                if !sample.watts.is_finite() || sample.watts < 0.0 {
                    continue;
                }
                any_valid_sample = true;
                // Settle active request attribution up to `now` using this tick's watts.
                settle_node_attribution(&mut live, &sample.node, now, Some(sample.watts));
                live.last_watts
                    .insert(sample.node.clone(), (now, sample.watts));

                let p_prev = live.last_power_tick_ts.insert(sample.node.clone(), now);
                let dt = match p_prev {
                    Some(prev) => (now - prev).clamp(0.0, POWER_MAX_TICK_DT_S),
                    None => 1.0,
                };
                if dt <= 0.0 {
                    continue;
                }

                // Use the exact sub-second duration covered by routed requests during [now - dt, now].
                // Only fall back to the endpoint `sample.active` flag when no routed request touched
                // this node during the interval (e.g. non-routed GPU work running directly on the host).
                let routed_active_s = live
                    .active_dt_since_tick
                    .remove(&sample.node)
                    .unwrap_or(0.0)
                    .clamp(0.0, dt);
                let active_frac = if routed_active_s > 0.0 {
                    (routed_active_s / dt).clamp(0.0, 1.0)
                } else if sample.active {
                    1.0
                } else {
                    0.0
                };

                // Split [now - dt, now] across minute boundaries so each minute bucket stays exact.
                let mut seg_start = now - dt;
                while seg_start < now - 1e-9 {
                    let m_ts = (seg_start.floor() as i64).div_euclid(60) * 60;
                    let m_end = (m_ts + 60) as f64;
                    let seg_end = now.min(m_end);
                    let seg_dt = (seg_end - seg_start).max(0.0);
                    if seg_dt <= 0.0 {
                        break;
                    }
                    let total_wh = sample.watts * seg_dt / 3600.0;
                    let active_wh = total_wh * active_frac;
                    let idle_wh = total_wh - active_wh;
                    let entry = live
                        .pending_minutes
                        .entry((m_ts, sample.node.clone()))
                        .or_insert_with(|| PowerMinuteDelta {
                            minute_ts: m_ts,
                            node: sample.node.clone(),
                            watts_ws: 0.0,
                            measured_s: 0.0,
                            active_wh: 0.0,
                            idle_wh: 0.0,
                            total_wh: 0.0,
                        });
                    entry.watts_ws += sample.watts * seg_dt;
                    entry.measured_s += seg_dt;
                    entry.active_wh += active_wh;
                    entry.idle_wh += idle_wh;
                    entry.total_wh += total_wh;
                    seg_start = seg_end;
                }
            }

            if any_valid_sample {
                let cluster_dt = match live.last_cluster_tick_ts {
                    Some(prev) if now > prev => {
                        live.last_cluster_tick_ts = Some(now);
                        (now - prev).clamp(0.0, POWER_MAX_TICK_DT_S)
                    }
                    Some(_) => 0.0,
                    None => {
                        live.last_cluster_tick_ts = Some(now);
                        1.0
                    }
                };
                if cluster_dt > 0.0 {
                    let mut seg_start = now - cluster_dt;
                    while seg_start < now - 1e-9 {
                        let m_ts = (seg_start.floor() as i64).div_euclid(60) * 60;
                        let m_end = (m_ts + 60) as f64;
                        let seg_end = now.min(m_end);
                        let seg_dt = (seg_end - seg_start).max(0.0);
                        if seg_dt <= 0.0 {
                            break;
                        }
                        let slot = live.pending_coverage.entry(m_ts).or_insert(0.0);
                        *slot = (*slot + seg_dt).min(60.0);
                        seg_start = seg_end;
                    }
                }
            }

            let flush_all = (now - live.last_flush_ts) >= POWER_FLUSH_INTERVAL_S;
            if flush_all {
                live.last_flush_ts = now;
                let pm = live.pending_minutes.drain().map(|(_, v)| v).collect();
                let cov = live
                    .pending_coverage
                    .drain()
                    .map(|(minute_ts, measured_s)| CoverageMinuteDelta {
                        minute_ts,
                        measured_s,
                    })
                    .collect();
                (pm, cov)
            } else {
                let old_keys: Vec<(i64, String)> = live
                    .pending_minutes
                    .keys()
                    .filter(|(m, _)| *m < cur_minute)
                    .cloned()
                    .collect();
                let mut out = Vec::with_capacity(old_keys.len());
                for k in old_keys {
                    if let Some(v) = live.pending_minutes.remove(&k) {
                        out.push(v);
                    }
                }
                let old_cov_keys: Vec<i64> = live
                    .pending_coverage
                    .keys()
                    .filter(|m| **m < cur_minute)
                    .copied()
                    .collect();
                let mut cov_out = Vec::with_capacity(old_cov_keys.len());
                for m in old_cov_keys {
                    if let Some(ms) = live.pending_coverage.remove(&m) {
                        cov_out.push(CoverageMinuteDelta {
                            minute_ts: m,
                            measured_s: ms,
                        });
                    }
                }
                (out, cov_out)
            }
        };

        if !to_flush.is_empty() || !cov_flush.is_empty() {
            if let Err(TrySendError::Full(DbMsg::UpsertPower(pm, cov)))
            | Err(TrySendError::Disconnected(DbMsg::UpsertPower(pm, cov))) =
                self.send_msg(DbMsg::UpsertPower(to_flush, cov_flush))
            {
                let mut recs = Vec::with_capacity(pm.len() + cov.len());
                recs.extend(pm.into_iter().map(SpoolRecord::Power));
                recs.extend(cov.into_iter().map(SpoolRecord::Coverage));
                self.persist_backpressure_records(recs, "power_channel_backpressure");
            }
        }
    }

    /// Flush any buffered in-memory power minute deltas to the DB actor.
    pub fn flush_power(&self) {
        let (to_flush, cov_flush): (Vec<PowerMinuteDelta>, Vec<CoverageMinuteDelta>) = {
            let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
            live.last_flush_ts = unix_now_s();
            let pm = live.pending_minutes.drain().map(|(_, v)| v).collect();
            let cov = live
                .pending_coverage
                .drain()
                .map(|(minute_ts, measured_s)| CoverageMinuteDelta {
                    minute_ts,
                    measured_s,
                })
                .collect();
            (pm, cov)
        };
        if !to_flush.is_empty() || !cov_flush.is_empty() {
            if let Err(TrySendError::Full(DbMsg::UpsertPower(pm, cov)))
            | Err(TrySendError::Disconnected(DbMsg::UpsertPower(pm, cov))) =
                self.send_msg(DbMsg::UpsertPower(to_flush, cov_flush))
            {
                let mut recs = Vec::with_capacity(pm.len() + cov.len());
                recs.extend(pm.into_iter().map(SpoolRecord::Power));
                recs.extend(cov.into_iter().map(SpoolRecord::Coverage));
                self.persist_backpressure_records(recs, "power_flush_backpressure");
            }
        }
    }

    /// Enqueue a finished request row without blocking the proxy hot path.
    pub fn record_request(&self, row: RequestStatsRow) {
        if let Err(TrySendError::Full(DbMsg::InsertRequest(r)))
        | Err(TrySendError::Disconnected(DbMsg::InsertRequest(r))) =
            self.send_msg(DbMsg::InsertRequest(Box::new(row)))
        {
            self.persist_backpressure_records(
                vec![SpoolRecord::Request(r)],
                "request_channel_backpressure",
            );
        }
    }

    /// Query historical stats synchronously (intended to be called inside `spawn_blocking`).
    pub fn query_history_blocking(&self, query: HistoryQuery) -> Result<Value, String> {
        self.flush_power();
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        match self.send_msg(DbMsg::Query(Box::new(PendingQuery {
            query,
            electricity_usd_per_kwh: self.electricity_usd_per_kwh,
            reply: reply_tx,
        }))) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                return Err("stats db queue is temporarily busy".to_string());
            }
            Err(TrySendError::Disconnected(_)) => {
                return Err("stats db worker closed".to_string());
            }
        }
        reply_rx
            .recv()
            .map_err(|_| "stats db worker dropped query".to_string())?
    }

    /// Async wrapper around `query_history_blocking` via `tokio::task::spawn_blocking`.
    pub async fn query_history(self: &Arc<Self>, query: HistoryQuery) -> Result<Value, String> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || store.query_history_blocking(query))
            .await
            .map_err(|e| format!("stats query join error: {e}"))?
    }

    /// Flush all buffered power deltas, close the channel, and join the DB worker,
    /// returning an error if neither SQLite nor the sibling spool could persist pending records.
    pub fn shutdown_checked(&self) -> Result<(), String> {
        self.flush_power();
        // Closing the sender signals EOF after all queued writes drain, so join can never deadlock.
        let _ = self.tx.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(handle) = self.worker.lock().unwrap_or_else(|e| e.into_inner()).take() {
            match handle.join() {
                Ok(res) => return res,
                Err(_) => return Err("stats db worker thread panicked".to_string()),
            }
        }
        Ok(())
    }

    /// Flush all buffered power deltas, close the channel, and join the DB worker cleanly.
    pub fn shutdown(&self) {
        let _ = self.shutdown_checked();
    }
}

impl Drop for StatsStore {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn settle_node_attribution(
    live: &mut LivePowerState,
    node: &str,
    now: f64,
    watts_override: Option<f64>,
) {
    let prev = live.last_attr_ts.insert(node.to_string(), now);
    let Some(prev_ts) = prev else {
        return;
    };
    let dt = (now - prev_ts).clamp(0.0, POWER_MAX_TICK_DT_S);
    if dt <= 0.0 {
        return;
    }
    let matching: Vec<String> = live
        .inflight
        .iter()
        .filter(|(_, infl)| infl.nodes.iter().any(|n| n == node))
        .map(|(rid, _)| rid.clone())
        .collect();
    if matching.is_empty() {
        return;
    }
    *live.active_dt_since_tick.entry(node.to_string()).or_insert(0.0) += dt;
    let watts = match watts_override {
        Some(w) if w.is_finite() && w >= 0.0 => w,
        _ => match live.last_watts.get(node) {
            Some(&(ts, w))
                if (now - ts) <= POWER_LAST_WATTS_FRESH_S && w.is_finite() && w >= 0.0 =>
            {
                w
            }
            _ => return,
        },
    };
    let share_wh = (watts * dt / 3600.0) / (matching.len() as f64);
    for rid in matching {
        if let Some(infl) = live.inflight.get_mut(&rid) {
            infl.wh += share_wh;
            infl.has_power = true;
        }
    }
}

fn dedup_nodes(nodes: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(nodes.len());
    for n in nodes {
        if !n.is_empty() && seen.insert(n.clone()) {
            out.push(n);
        }
    }
    out
}

fn open_and_init_db(path: Option<&Path>) -> Result<Connection, String> {
    let conn = match path {
        Some(p) => {
            if let Some(parent) = p.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)
                        .map_err(|e| format!("failed creating stats db dir: {e}"))?;
                }
            }
            let c = Connection::open(p)
                .map_err(|e| format!("failed opening stats db {}: {e}", p.display()))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o600));
            }
            c
        }
        None => Connection::open_in_memory()
            .map_err(|e| format!("failed opening in-memory stats db: {e}"))?,
    };

    conn.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(|e| format!("failed setting stats db busy_timeout: {e}"))?;

    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         CREATE TABLE IF NOT EXISTS meta (
             key TEXT PRIMARY KEY,
             value TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS requests (
             id TEXT PRIMARY KEY,
             ts_start REAL NOT NULL,
             ts_end REAL NOT NULL,
             method TEXT NOT NULL,
             path TEXT NOT NULL,
             model TEXT,
             swarm TEXT,
             member TEXT,
             session_id TEXT,
             sticky_key TEXT,
             ua TEXT,
             group_name TEXT,
             mode TEXT,
             status INTEGER,
             is_error INTEGER NOT NULL DEFAULT 0,
             prompt_tokens INTEGER,
             cached_tokens INTEGER,
             completion_tokens INTEGER,
             ttfb_ms REAL,
             ttft_ms REAL,
             dur_ms REAL,
             total_ms REAL,
             bytes_in INTEGER NOT NULL DEFAULT 0,
             bytes_out INTEGER NOT NULL DEFAULT 0,
             active_wh REAL,
             prompt_tokens_incomplete INTEGER NOT NULL DEFAULT 0,
             from_backfill INTEGER NOT NULL DEFAULT 0
         );
         CREATE INDEX IF NOT EXISTS idx_requests_ts_end ON requests(ts_end);
         CREATE INDEX IF NOT EXISTS idx_requests_model_ts ON requests(model, ts_end);
         CREATE INDEX IF NOT EXISTS idx_requests_swarm_ts ON requests(swarm, ts_end);
         CREATE INDEX IF NOT EXISTS idx_requests_session_ts ON requests(session_id, ts_end);
         CREATE TABLE IF NOT EXISTS power_minutes (
             minute_ts INTEGER NOT NULL,
             node TEXT NOT NULL,
             watts_sum REAL NOT NULL,
             measured_s REAL NOT NULL,
             active_wh REAL NOT NULL,
             idle_wh REAL NOT NULL,
             total_wh REAL NOT NULL,
             PRIMARY KEY (minute_ts, node)
         );
         CREATE INDEX IF NOT EXISTS idx_power_minutes_ts ON power_minutes(minute_ts);
         CREATE TABLE IF NOT EXISTS power_minute_coverage (
             minute_ts INTEGER PRIMARY KEY,
             measured_s REAL NOT NULL
         );
         CREATE TABLE IF NOT EXISTS applied_spools (
             batch_id TEXT PRIMARY KEY,
             applied_at REAL NOT NULL
         );",
    )
    .map_err(|e| format!("failed initializing stats db schema: {e}"))?;

    ensure_request_column(
        &conn,
        "prompt_tokens_incomplete",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    ensure_request_column(&conn, "from_backfill", "INTEGER NOT NULL DEFAULT 0")?;

    Ok(conn)
}

fn ensure_request_column(conn: &Connection, col_name: &str, col_def: &str) -> Result<(), String> {
    let mut stmt = conn
        .prepare("PRAGMA table_info(requests)")
        .map_err(|e| format!("table_info prepare error: {e}"))?;
    let cols: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(|e| format!("table_info query error: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("table_info row error: {e}"))?;
    if !cols.iter().any(|c| c == col_name) {
        conn.execute(
            &format!("ALTER TABLE requests ADD COLUMN {col_name} {col_def}"),
            [],
        )
        .map_err(|e| format!("migrate requests.{col_name} error: {e}"))?;
    }
    Ok(())
}

fn merge_power_delta(
    pending_power: &mut HashMap<(i64, String), PowerMinuteDelta>,
    p: PowerMinuteDelta,
) {
    let key = (p.minute_ts, p.node.clone());
    let entry = pending_power.entry(key).or_insert_with(|| PowerMinuteDelta {
        minute_ts: p.minute_ts,
        node: p.node,
        watts_ws: 0.0,
        measured_s: 0.0,
        active_wh: 0.0,
        idle_wh: 0.0,
        total_wh: 0.0,
    });
    entry.watts_ws += p.watts_ws;
    entry.measured_s = (entry.measured_s + p.measured_s).min(60.0);
    entry.active_wh += p.active_wh;
    entry.idle_wh += p.idle_wh;
    entry.total_wh += p.total_wh;
}

fn merge_coverage_delta(pending_coverage: &mut HashMap<i64, f64>, c: CoverageMinuteDelta) {
    let slot = pending_coverage.entry(c.minute_ts).or_insert(0.0);
    *slot = (*slot + c.measured_s).min(60.0);
}

#[allow(clippy::too_many_arguments)]
fn spill_buffers_to_disk(
    buffered_reqs: &mut VecDeque<RequestStatsRow>,
    pending_power: &mut HashMap<(i64, String), PowerMinuteDelta>,
    pending_coverage: &mut HashMap<i64, f64>,
    spool: &SpoolState,
    write_errors: &AtomicU64,
    dropped_writes: &AtomicU64,
    context: &str,
    evict_on_error: bool,
) -> Result<(), String> {
    let mut records =
        Vec::with_capacity(buffered_reqs.len() + pending_power.len() + pending_coverage.len());
    for r in buffered_reqs.iter() {
        records.push(SpoolRecord::Request(Box::new(r.clone())));
    }
    for p in pending_power.values() {
        records.push(SpoolRecord::Power(p.clone()));
    }
    for (&minute_ts, &measured_s) in pending_coverage.iter() {
        records.push(SpoolRecord::Coverage(CoverageMinuteDelta {
            minute_ts,
            measured_s,
        }));
    }
    if records.is_empty() {
        return Ok(());
    }
    let total = records.len();
    if let Err(err) = spool.persist_records(&records) {
        write_errors.fetch_add(1, Ordering::Relaxed);
        if evict_on_error {
            // Only evict oldest excess strictly above the RAM cap so newest records stay
            // buffered and can still flush if the DB/disk recovers before shutdown.
            let mut dropped = 0u64;
            while buffered_reqs.len() > MAX_PENDING_REQS {
                buffered_reqs.pop_front();
                dropped += 1;
            }
            if pending_power.len() > MAX_PENDING_POWER_BUCKETS {
                let mut keys: Vec<(i64, String)> = pending_power.keys().cloned().collect();
                keys.sort_by_key(|(m, _)| *m);
                let excess = pending_power.len() - MAX_PENDING_POWER_BUCKETS;
                for k in keys.into_iter().take(excess) {
                    if pending_power.remove(&k).is_some() {
                        dropped += 1;
                    }
                }
            }
            if pending_coverage.len() > MAX_PENDING_POWER_BUCKETS {
                let mut keys: Vec<i64> = pending_coverage.keys().copied().collect();
                keys.sort_unstable();
                let excess = pending_coverage.len() - MAX_PENDING_POWER_BUCKETS;
                for k in keys.into_iter().take(excess) {
                    if pending_coverage.remove(&k).is_some() {
                        dropped += 1;
                    }
                }
            }
            if dropped > 0 {
                dropped_writes.fetch_add(dropped, Ordering::Relaxed);
            }
            emit_structured_log(&json!({
                "event": "stats_db_write_dropped",
                "context": context,
                "dropped_records": dropped,
                "retained_requests": buffered_reqs.len(),
                "error": err,
            }));
        } else {
            dropped_writes.fetch_add(total as u64, Ordering::Relaxed);
            emit_structured_log(&json!({
                "event": "stats_db_shutdown_spool_error",
                "context": context,
                "lost_records": total,
                "error": err,
            }));
        }
        return Err(err);
    }
    buffered_reqs.clear();
    pending_power.clear();
    pending_coverage.clear();
    emit_structured_log(&json!({
        "event": "stats_db_spilled_to_disk",
        "context": context,
        "spilled_records": total,
    }));
    Ok(())
}

fn replay_spool_if_present(
    conn: &mut Connection,
    spool: &SpoolState,
    write_errors: &AtomicU64,
) {
    let Some(ref spool_path) = spool.path else {
        return;
    };
    if !spool.has_pending.load(Ordering::Acquire) {
        return;
    }
    let replaying_path = replaying_path_for(spool_path);
    for _ in 0..2 {
        if !replaying_path.exists() {
            let _guard = spool.lock.lock().unwrap_or_else(|e| e.into_inner());
            if spool_path.exists() {
                if let Err(err) = std::fs::rename(spool_path, &replaying_path) {
                    write_errors.fetch_add(1, Ordering::Relaxed);
                    emit_structured_log(&json!({
                        "event": "stats_db_spool_rename_error",
                        "error": err.to_string(),
                    }));
                    return;
                }
            } else {
                spool.has_pending.store(false, Ordering::Release);
                return;
            }
        }
        let raw_bytes = match std::fs::read(&replaying_path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                spool.has_pending.store(false, Ordering::Release);
                return;
            }
            Err(err) => {
                write_errors.fetch_add(1, Ordering::Relaxed);
                emit_structured_log(&json!({
                    "event": "stats_db_spool_read_error",
                    "error": err.to_string(),
                }));
                return;
            }
        };
        let mut hasher = Sha256::new();
        hasher.update(&raw_bytes);
        let batch_id = hex::encode(hasher.finalize());

        let mut reqs: VecDeque<RequestStatsRow> = VecDeque::new();
        let mut power: HashMap<(i64, String), PowerMinuteDelta> = HashMap::new();
        let mut cov: HashMap<i64, f64> = HashMap::new();
        for line in std::str::from_utf8(&raw_bytes).unwrap_or("").lines() {
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str::<SpoolRecord>(line) {
                Ok(SpoolRecord::Request(r)) => reqs.push_back(*r),
                Ok(SpoolRecord::Power(p)) => merge_power_delta(&mut power, p),
                Ok(SpoolRecord::Coverage(c)) => merge_coverage_delta(&mut cov, c),
                Err(_) => continue,
            }
        }
        let power_slice: Vec<PowerMinuteDelta> = power.into_values().collect();
        let cov_slice: Vec<CoverageMinuteDelta> = cov
            .into_iter()
            .map(|(minute_ts, measured_s)| CoverageMinuteDelta {
                minute_ts,
                measured_s,
            })
            .collect();
        match flush_write_batch_with_spool_id(
            conn,
            &reqs,
            &power_slice,
            &cov_slice,
            Some(&batch_id),
        ) {
            Ok(()) => {
                cleanup_replayed_spool(&replaying_path);
                let more = {
                    let _guard = spool.lock.lock().unwrap_or_else(|e| e.into_inner());
                    let exists = spool_path.exists();
                    if !exists {
                        spool.has_pending.store(false, Ordering::Release);
                    }
                    exists
                };
                if !more {
                    return;
                }
            }
            Err(err) => {
                write_errors.fetch_add(1, Ordering::Relaxed);
                emit_structured_log(&json!({
                    "event": "stats_db_spool_replay_error",
                    "error": err.to_string(),
                }));
                return;
            }
        }
    }
}

fn run_db_actor(
    mut conn: Connection,
    rx: mpsc::Receiver<DbMsg>,
    write_errors: Arc<AtomicU64>,
    dropped_writes: Arc<AtomicU64>,
    spool: Arc<SpoolState>,
) -> Result<(), String> {
    let mut buffered_reqs: VecDeque<RequestStatsRow> = VecDeque::new();
    let mut pending_power: HashMap<(i64, String), PowerMinuteDelta> = HashMap::new();
    let mut pending_coverage: HashMap<i64, f64> = HashMap::new();

    // Recover any records spilled by a prior run before handling queries.
    replay_spool_if_present(&mut conn, &spool, &write_errors);

    while let Ok(mut msg) = rx.recv() {
        let mut query_opt: Option<PendingQuery> = None;
        let mut backfill_paths: Vec<PathBuf> = Vec::new();

        loop {
            match msg {
                DbMsg::InsertRequest(r) => {
                    buffered_reqs.push_back(*r);
                }
                DbMsg::UpsertPower(deltas, cov_deltas) => {
                    for p in deltas {
                        merge_power_delta(&mut pending_power, p);
                    }
                    for c in cov_deltas {
                        merge_coverage_delta(&mut pending_coverage, c);
                    }
                }
                DbMsg::BackfillJsonl(p) => backfill_paths.push(p),
                DbMsg::Query(q) => {
                    query_opt = Some(*q);
                }
            }
            if query_opt.is_some() || buffered_reqs.len() >= 128 {
                break;
            }
            match rx.try_recv() {
                Ok(next) => msg = next,
                Err(_) => break,
            }
        }

        if !buffered_reqs.is_empty() || !pending_power.is_empty() || !pending_coverage.is_empty() {
            let power_slice: Vec<PowerMinuteDelta> = pending_power.values().cloned().collect();
            let cov_slice: Vec<CoverageMinuteDelta> = pending_coverage
                .iter()
                .map(|(&minute_ts, &measured_s)| CoverageMinuteDelta {
                    minute_ts,
                    measured_s,
                })
                .collect();
            match flush_write_batch(&mut conn, &buffered_reqs, &power_slice, &cov_slice) {
                Ok(()) => {
                    buffered_reqs.clear();
                    pending_power.clear();
                    pending_coverage.clear();
                    replay_spool_if_present(&mut conn, &spool, &write_errors);
                }
                Err(err) => {
                    write_errors.fetch_add(1, Ordering::Relaxed);
                    emit_structured_log(&json!({
                        "event": "stats_db_write_error",
                        "error": err.to_string(),
                        "pending_requests": buffered_reqs.len(),
                        "pending_power": pending_power.len(),
                    }));
                    // Enforce strict memory caps under sustained DB failures by spilling to disk.
                    if buffered_reqs.len() >= MAX_PENDING_REQS
                        || pending_power.len() >= MAX_PENDING_POWER_BUCKETS
                        || pending_coverage.len() >= MAX_PENDING_POWER_BUCKETS
                    {
                        let _ = spill_buffers_to_disk(
                            &mut buffered_reqs,
                            &mut pending_power,
                            &mut pending_coverage,
                            &spool,
                            &write_errors,
                            &dropped_writes,
                            "worker_buffer_cap",
                            true,
                        );
                    }
                }
            }
        } else if spool.has_pending.load(Ordering::Acquire) {
            replay_spool_if_present(&mut conn, &spool, &write_errors);
        }

        for path in backfill_paths {
            if let Err(err) = run_jsonl_backfill(&mut conn, &path) {
                write_errors.fetch_add(1, Ordering::Relaxed);
                emit_structured_log(&json!({
                    "event": "stats_db_backfill_error",
                    "path": path.to_string_lossy(),
                    "error": err,
                }));
            }
        }

        if let Some(pq) = query_opt {
            let res = execute_history_query(
                &conn,
                &pq.query,
                pq.electricity_usd_per_kwh,
                write_errors.load(Ordering::Relaxed),
                dropped_writes.load(Ordering::Relaxed),
            );
            let _ = pq.reply.send(res);
        }
    }

    // Final flush on channel close: use a bounded busy_timeout so shutdown never exceeds a
    // supervisor SIGTERM grace period, retry briefly against transient lock contention, and
    // spill any remaining records to the sibling spool file so shutdown never loses history.
    if !buffered_reqs.is_empty() || !pending_power.is_empty() || !pending_coverage.is_empty() {
        let _ = conn.busy_timeout(Duration::from_millis(100));
        let power_slice: Vec<PowerMinuteDelta> = pending_power.values().cloned().collect();
        let cov_slice: Vec<CoverageMinuteDelta> = pending_coverage
            .iter()
            .map(|(&minute_ts, &measured_s)| CoverageMinuteDelta {
                minute_ts,
                measured_s,
            })
            .collect();
        let mut flushed = false;
        for attempt in 0..SHUTDOWN_FLUSH_ATTEMPTS {
            match flush_write_batch(&mut conn, &buffered_reqs, &power_slice, &cov_slice) {
                Ok(()) => {
                    buffered_reqs.clear();
                    pending_power.clear();
                    pending_coverage.clear();
                    flushed = true;
                    break;
                }
                Err(err) => {
                    if attempt + 1 < SHUTDOWN_FLUSH_ATTEMPTS {
                        thread::sleep(Duration::from_millis(20u64 << attempt));
                    } else {
                        write_errors.fetch_add(1, Ordering::Relaxed);
                        emit_structured_log(&json!({
                            "event": "stats_db_shutdown_flush_error",
                            "error": err.to_string(),
                            "pending_requests": buffered_reqs.len(),
                            "pending_power": pending_power.len(),
                        }));
                    }
                }
            }
        }
        if !flushed {
            return spill_buffers_to_disk(
                &mut buffered_reqs,
                &mut pending_power,
                &mut pending_coverage,
                &spool,
                &write_errors,
                &dropped_writes,
                "shutdown_final_flush",
                false,
            );
        }
    }
    Ok(())
}

fn flush_write_batch(
    conn: &mut Connection,
    reqs: &VecDeque<RequestStatsRow>,
    power: &[PowerMinuteDelta],
    coverage: &[CoverageMinuteDelta],
) -> rusqlite::Result<()> {
    flush_write_batch_with_spool_id(conn, reqs, power, coverage, None)
}

fn flush_write_batch_with_spool_id(
    conn: &mut Connection,
    reqs: &VecDeque<RequestStatsRow>,
    power: &[PowerMinuteDelta],
    coverage: &[CoverageMinuteDelta],
    spool_batch_id: Option<&str>,
) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    if let Some(batch_id) = spool_batch_id {
        let already: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM applied_spools WHERE batch_id = ?1",
                params![batch_id],
                |row| row.get(0),
            )
            .optional()?;
        if already.is_some() {
            tx.commit()?;
            return Ok(());
        }
    }
    if !reqs.is_empty() {
        let mut stmt = tx.prepare_cached(
            "INSERT OR REPLACE INTO requests (
                id, ts_start, ts_end, method, path, model, swarm, member, session_id, sticky_key,
                ua, group_name, mode, status, is_error, prompt_tokens, cached_tokens,
                completion_tokens, ttfb_ms, ttft_ms, dur_ms, total_ms, bytes_in, bytes_out,
                active_wh, prompt_tokens_incomplete, from_backfill
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10,
                ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                ?18, ?19, ?20, ?21, ?22, ?23, ?24,
                ?25, ?26, ?27
            )",
        )?;
        for r in reqs {
            stmt.execute(params![
                r.id,
                r.ts_start,
                r.ts_end,
                r.method,
                r.path,
                r.model,
                r.swarm,
                r.member,
                r.session_id,
                r.sticky_key,
                r.ua,
                r.group_name,
                r.mode,
                r.status,
                if r.is_error { 1i64 } else { 0i64 },
                r.prompt_tokens.map(|v| v as i64),
                r.cached_tokens.map(|v| v as i64),
                r.completion_tokens.map(|v| v as i64),
                r.ttfb_ms,
                r.ttft_ms,
                r.dur_ms,
                r.total_ms,
                r.bytes_in as i64,
                r.bytes_out as i64,
                r.active_wh,
                if r.prompt_tokens_incomplete { 1i64 } else { 0i64 },
                if r.from_backfill { 1i64 } else { 0i64 },
            ])?;
        }
    }

    if !power.is_empty() {
        let mut stmt = tx.prepare_cached(
            "INSERT INTO power_minutes (
                minute_ts, node, watts_sum, measured_s, active_wh, idle_wh, total_wh
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(minute_ts, node) DO UPDATE SET
                watts_sum = watts_sum + excluded.watts_sum,
                measured_s = MIN(60.0, measured_s + excluded.measured_s),
                active_wh = active_wh + excluded.active_wh,
                idle_wh = idle_wh + excluded.idle_wh,
                total_wh = total_wh + excluded.total_wh",
        )?;
        for p in power {
            stmt.execute(params![
                p.minute_ts,
                p.node,
                p.watts_ws,
                p.measured_s.min(60.0),
                p.active_wh,
                p.idle_wh,
                p.total_wh,
            ])?;
        }
    }

    if !coverage.is_empty() {
        let mut stmt = tx.prepare_cached(
            "INSERT INTO power_minute_coverage (minute_ts, measured_s)
             VALUES (?1, ?2)
             ON CONFLICT(minute_ts) DO UPDATE SET
                 measured_s = MIN(60.0, measured_s + excluded.measured_s)",
        )?;
        for c in coverage {
            stmt.execute(params![c.minute_ts, c.measured_s.min(60.0)])?;
        }
    }

    if let Some(batch_id) = spool_batch_id {
        tx.execute(
            "INSERT INTO applied_spools (batch_id, applied_at) VALUES (?1, ?2)",
            params![batch_id, unix_now_s()],
        )?;
    }

    tx.commit()
}

fn file_backfill_sig(meta: &std::fs::Metadata) -> String {
    let mtime_ns = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{}:{mtime_ns}", meta.len())
}

fn run_jsonl_backfill(conn: &mut Connection, path: &Path) -> Result<(), String> {
    let mut rotated = OsString::from(path.as_os_str());
    rotated.push(".1");
    let sources = [PathBuf::from(rotated), path.to_path_buf()];

    let mut to_import: Vec<(PathBuf, String, String)> = Vec::new();
    for src in &sources {
        let meta = match std::fs::metadata(src) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("stat {} failed: {e}", src.display())),
        };
        let canon = std::fs::canonicalize(src).unwrap_or_else(|_| src.clone());
        let sig_key = format!("backfill_v3_sig:{}", canon.to_string_lossy());
        let cur_sig = file_backfill_sig(&meta);
        let prev_sig: Option<String> = conn
            .query_row(
                "SELECT value FROM meta WHERE key = ?1",
                params![sig_key],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| format!("meta query error: {e}"))?;
        if prev_sig.as_deref() == Some(cur_sig.as_str()) {
            continue;
        }
        to_import.push((src.clone(), sig_key, cur_sig));
    }

    if to_import.is_empty() {
        return Ok(());
    }

    let tx = conn
        .transaction()
        .map_err(|e| format!("backfill begin tx error: {e}"))?;
    {
        let mut stmt = tx
            .prepare(
                "INSERT INTO requests (
                    id, ts_start, ts_end, method, path, model, swarm, member, session_id, sticky_key,
                    ua, group_name, mode, status, is_error, prompt_tokens, cached_tokens,
                    completion_tokens, ttfb_ms, ttft_ms, dur_ms, total_ms, bytes_in, bytes_out,
                    active_wh, prompt_tokens_incomplete, from_backfill
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10,
                    ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                    ?18, ?19, ?20, ?21, ?22, ?23, ?24,
                    ?25, ?26, 1
                )
                ON CONFLICT(id) DO UPDATE SET
                    model = COALESCE(requests.model, excluded.model),
                    swarm = COALESCE(requests.swarm, excluded.swarm),
                    member = COALESCE(requests.member, excluded.member),
                    session_id = COALESCE(requests.session_id, excluded.session_id),
                    prompt_tokens = CASE
                        WHEN excluded.prompt_tokens_incomplete = 0 AND excluded.prompt_tokens IS NOT NULL THEN excluded.prompt_tokens
                        WHEN requests.from_backfill != 0 AND excluded.prompt_tokens IS NOT NULL THEN excluded.prompt_tokens
                        WHEN requests.prompt_tokens IS NULL THEN excluded.prompt_tokens
                        ELSE requests.prompt_tokens
                    END,
                    cached_tokens = CASE
                        WHEN excluded.prompt_tokens_incomplete = 0 AND excluded.prompt_tokens IS NOT NULL THEN excluded.cached_tokens
                        WHEN requests.from_backfill != 0 AND excluded.prompt_tokens IS NOT NULL THEN excluded.cached_tokens
                        WHEN requests.cached_tokens IS NULL THEN excluded.cached_tokens
                        ELSE requests.cached_tokens
                    END,
                    prompt_tokens_incomplete = CASE
                        WHEN excluded.prompt_tokens_incomplete = 0 AND excluded.prompt_tokens IS NOT NULL THEN 0
                        WHEN requests.from_backfill != 0 THEN excluded.prompt_tokens_incomplete
                        WHEN requests.prompt_tokens IS NULL THEN excluded.prompt_tokens_incomplete
                        ELSE requests.prompt_tokens_incomplete
                    END,
                    completion_tokens = COALESCE(excluded.completion_tokens, requests.completion_tokens),
                    active_wh = COALESCE(requests.active_wh, excluded.active_wh)",
            )
            .map_err(|e| format!("backfill prepare error: {e}"))?;

        for (src, _, _) in &to_import {
            let file =
                File::open(src).map_err(|e| format!("open {} failed: {e}", src.display()))?;
            let reader = BufReader::new(file);
            for line in reader.lines() {
                let line = line.map_err(|e| format!("read {} failed: {e}", src.display()))?;
                if line.trim().is_empty() {
                    continue;
                }
                let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                let Some(row) = parse_jsonl_row(&obj) else {
                    continue;
                };
                stmt.execute(params![
                    row.id,
                    row.ts_start,
                    row.ts_end,
                    row.method,
                    row.path,
                    row.model,
                    row.swarm,
                    row.member,
                    row.session_id,
                    row.sticky_key,
                    row.ua,
                    row.group_name,
                    row.mode,
                    row.status,
                    if row.is_error { 1i64 } else { 0i64 },
                    row.prompt_tokens.map(|v| v as i64),
                    row.cached_tokens.map(|v| v as i64),
                    row.completion_tokens.map(|v| v as i64),
                    row.ttfb_ms,
                    row.ttft_ms,
                    row.dur_ms,
                    row.total_ms,
                    row.bytes_in as i64,
                    row.bytes_out as i64,
                    row.active_wh,
                    if row.prompt_tokens_incomplete { 1i64 } else { 0i64 },
                ])
                .map_err(|e| format!("backfill insert error: {e}"))?;
            }
        }
    }
    for (_, sig_key, cur_sig) in to_import {
        tx.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
            params![sig_key, cur_sig],
        )
        .map_err(|e| format!("backfill meta update error: {e}"))?;
    }
    tx.commit()
        .map_err(|e| format!("backfill commit error: {e}"))
}

/// Convert a live structured request log entry into a `RequestStatsRow` with optional `active_wh`.
pub fn row_from_log_entry(entry: &Value, active_wh: Option<f64>) -> Option<RequestStatsRow> {
    let obj = entry.as_object()?;
    let mut row = parse_jsonl_row(obj)?;
    row.from_backfill = false;
    row.prompt_tokens_incomplete = false;
    if active_wh.is_some() {
        row.active_wh = active_wh;
    }
    Some(row)
}

fn parse_jsonl_row(obj: &serde_json::Map<String, Value>) -> Option<RequestStatsRow> {
    let ts_start = obj.get("ts_start")?.as_f64()?;
    let ts_end = obj.get("ts_end").and_then(|v| v.as_f64()).unwrap_or(ts_start);
    if !ts_start.is_finite() || !ts_end.is_finite() {
        return None;
    }
    let method = obj
        .get("method")
        .and_then(|v| v.as_str())
        .unwrap_or("POST")
        .to_string();
    let path = obj
        .get("path")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if path.starts_with("/metrics") {
        return None;
    }
    let sticky_key = non_empty_opt(obj.get("key").and_then(|v| v.as_str()));
    let session_id =
        non_empty_opt(obj.get("session_id").and_then(|v| v.as_str())).or_else(|| sticky_key.clone());
    let bytes_in = obj.get("bytes_in").and_then(|v| v.as_u64()).unwrap_or(0);
    let bytes_out = obj.get("bytes_out").and_then(|v| v.as_u64()).unwrap_or(0);
    let id = match non_empty_opt(obj.get("id").and_then(|v| v.as_str())) {
        Some(existing) => existing,
        None => {
            let mut h = Sha256::new();
            h.update(format!(
                "legacy:{ts_start:.6}:{ts_end:.6}:{path}:{bytes_in}:{bytes_out}:{}",
                sticky_key.as_deref().unwrap_or("")
            ));
            let digest = h.finalize();
            hex::encode(&digest[..8])
        }
    };

    let raw_cached = obj.get("cached_tokens").and_then(|v| v.as_u64());
    let cache_creation_tokens = obj.get("cache_creation_tokens").and_then(|v| v.as_u64());
    let (prompt_tokens, cached_tokens, prompt_tokens_incomplete) = if let Some(norm_pt) =
        obj.get("stats_prompt_tokens").and_then(|v| v.as_u64())
    {
        (Some(norm_pt), raw_cached, false)
    } else {
        let raw_pt = obj.get("prompt_tokens").and_then(|v| v.as_u64());
        if path == "/v1/messages" {
            // Legacy `/v1/messages` logs dropped `cache_creation_input_tokens`. Reconstruct the
            // exact total when `cache_creation_tokens` was logged; otherwise keep the known
            // lower bound (`input + cached`) and flag `prompt_tokens_incomplete = true` so the
            // summary surfaces incompleteness and excludes it from cache hit rate ratios.
            if let Some(cc) = cache_creation_tokens {
                let total = raw_pt
                    .unwrap_or(0)
                    .saturating_add(raw_cached.unwrap_or(0))
                    .saturating_add(cc);
                (Some(total), raw_cached, false)
            } else if raw_pt.is_some() || raw_cached.is_some() {
                let lower_bound = raw_pt.unwrap_or(0).saturating_add(raw_cached.unwrap_or(0));
                (Some(lower_bound), raw_cached, true)
            } else {
                (None, raw_cached, false)
            }
        } else {
            (raw_pt, raw_cached, false)
        }
    };

    Some(RequestStatsRow {
        id,
        ts_start,
        ts_end,
        method,
        path,
        model: non_empty_opt(obj.get("model").and_then(|v| v.as_str())),
        swarm: non_empty_opt(obj.get("swarm").and_then(|v| v.as_str())),
        member: non_empty_opt(obj.get("member").and_then(|v| v.as_str())),
        session_id,
        sticky_key,
        ua: non_empty_opt(obj.get("ua").and_then(|v| v.as_str())),
        group_name: non_empty_opt(obj.get("group").and_then(|v| v.as_str())),
        mode: non_empty_opt(obj.get("mode").and_then(|v| v.as_str())),
        status: obj.get("status").and_then(|v| v.as_i64()),
        is_error: obj.get("error").and_then(|v| v.as_bool()).unwrap_or(false),
        prompt_tokens,
        cached_tokens,
        completion_tokens: obj.get("completion_tokens").and_then(|v| v.as_u64()),
        ttfb_ms: obj.get("ttfb_ms").and_then(|v| v.as_f64()).filter(|v| v.is_finite()),
        ttft_ms: obj.get("ttft_ms").and_then(|v| v.as_f64()).filter(|v| v.is_finite()),
        dur_ms: obj.get("dur_ms").and_then(|v| v.as_f64()).filter(|v| v.is_finite()),
        total_ms: obj.get("total_ms").and_then(|v| v.as_f64()).filter(|v| v.is_finite()),
        bytes_in,
        bytes_out,
        active_wh: obj
            .get("active_wh")
            .and_then(|v| v.as_f64())
            .filter(|v| v.is_finite() && *v >= 0.0),
        prompt_tokens_incomplete,
        from_backfill: true,
    })
}

fn non_empty_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

#[derive(Debug, Default)]
struct SqlFilter {
    clauses: Vec<String>,
    params: Vec<rusqlite::types::Value>,
}

impl SqlFilter {
    fn build(
        since: Option<f64>,
        model: Option<&str>,
        model_missing: bool,
        swarm: Option<&str>,
        member: Option<&str>,
        member_missing: bool,
        session: Option<&str>,
    ) -> Self {
        let mut f = Self::default();
        if let Some(s) = since {
            f.push_cmp("ts_end >= ?", rusqlite::types::Value::Real(s));
        }
        if model_missing {
            f.clauses.push("model IS NULL".to_string());
        } else if let Some(m) = model {
            f.push_cmp("model = ?", rusqlite::types::Value::Text(m.to_string()));
        }
        if let Some(sw) = swarm {
            f.push_cmp("swarm = ?", rusqlite::types::Value::Text(sw.to_string()));
        }
        if member_missing {
            f.clauses.push("member IS NULL".to_string());
        } else if let Some(mb) = member {
            f.push_cmp("member = ?", rusqlite::types::Value::Text(mb.to_string()));
        }
        if let Some(sess) = session {
            f.push_cmp(
                "COALESCE(session_id, sticky_key) = ?",
                rusqlite::types::Value::Text(sess.to_string()),
            );
        }
        f
    }

    fn push_cmp(&mut self, expr: &str, val: rusqlite::types::Value) {
        self.params.push(val);
        self.clauses.push(expr.to_string());
    }

    fn where_sql(&self) -> String {
        if self.clauses.is_empty() {
            "1 = 1".to_string()
        } else {
            self.clauses.join(" AND ")
        }
    }

    fn as_params(&self) -> Vec<&dyn ToSql> {
        self.params.iter().map(|v| v as &dyn ToSql).collect()
    }
}

fn execute_history_query(
    conn: &Connection,
    q: &HistoryQuery,
    electricity_usd_per_kwh: f64,
    write_errors: u64,
    dropped_writes: u64,
) -> Result<Value, String> {
    let now = q.now;
    let first_request_ts: Option<f64> = conn
        .query_row("SELECT MIN(ts_end) FROM requests", [], |row| row.get(0))
        .map_err(|e| format!("stats query error: {e}"))?;
    let total_requests_in_db: i64 = conn
        .query_row("SELECT COUNT(*) FROM requests", [], |row| row.get(0))
        .map_err(|e| format!("stats query error: {e}"))?;
    let first_power_ts: Option<f64> = conn
        .query_row(
            "SELECT MIN(minute_ts) FROM power_minutes",
            [],
            |row| row.get::<_, Option<i64>>(0).map(|opt| opt.map(|v| v as f64)),
        )
        .map_err(|e| format!("stats query error: {e}"))?;

    let since: Option<f64> = q.window.duration_s().map(|d| now - d);
    let span_s = match since {
        Some(s) => (now - s).max(1.0),
        None => {
            let earliest = [first_request_ts, first_power_ts]
                .into_iter()
                .flatten()
                .reduce(f64::min);
            earliest.map(|e| (now - e).max(60.0)).unwrap_or(3600.0)
        }
    };
    let bucket_s = q.window.bucket_s(span_s);

    let filter = SqlFilter::build(
        since,
        q.model.as_deref(),
        q.model_missing,
        q.swarm.as_deref(),
        q.member.as_deref(),
        q.member_missing,
        q.session.as_deref(),
    );
    let where_sql = filter.where_sql();
    let params_vec = filter.as_params();

    // 1. Summary aggregates
    let summary_sql = format!(
        "SELECT
            COUNT(*),
            SUM(CASE WHEN is_error != 0 THEN 1 ELSE 0 END),
            SUM(COALESCE(prompt_tokens, 0)),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MIN(cached_tokens, prompt_tokens) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MAX(prompt_tokens - cached_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens IS NOT NULL AND (cached_tokens IS NULL OR prompt_tokens_incomplete != 0) THEN prompt_tokens ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN prompt_tokens ELSE 0 END),
            SUM(COALESCE(completion_tokens, 0)),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN completion_tokens ELSE 0 END),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN (dur_ms - ttft_ms) / 1000.0 ELSE 0.0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL AND ttft_ms IS NOT NULL AND ttft_ms > 0 THEN MAX(prompt_tokens - cached_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL AND ttft_ms IS NOT NULL AND ttft_ms > 0 AND MAX(prompt_tokens - cached_tokens, 0) > 0 THEN ttft_ms / 1000.0 ELSE 0.0 END),
            SUM(bytes_in),
            SUM(bytes_out),
            SUM(COALESCE(active_wh, 0.0)),
            SUM(CASE WHEN active_wh IS NOT NULL THEN 1 ELSE 0 END),
            COUNT(ttft_ms),
            SUM(CASE WHEN prompt_tokens_incomplete != 0 THEN 1 ELSE 0 END)
         FROM requests WHERE {where_sql}"
    );
    struct SummaryRaw {
        requests: i64,
        errors: i64,
        prompt_tokens: i64,
        cached_tokens: i64,
        uncached_tokens: i64,
        unknown_cache_tokens: i64,
        known_cache_prompt_tokens: i64,
        completion_tokens: i64,
        dec_tok_sum: i64,
        dec_s_sum: f64,
        pre_tok_sum: i64,
        pre_s_sum: f64,
        bytes_in: i64,
        bytes_out: i64,
        attributed_active_wh_raw: f64,
        attributed_requests: i64,
        ttft_count: i64,
        incomplete_prompt_requests: i64,
    }

    let raw = conn
        .query_row(&summary_sql, params_vec.as_slice(), |row| {
            Ok(SummaryRaw {
                requests: row.get::<_, Option<i64>>(0)?.unwrap_or(0),
                errors: row.get::<_, Option<i64>>(1)?.unwrap_or(0),
                prompt_tokens: row.get::<_, Option<i64>>(2)?.unwrap_or(0),
                cached_tokens: row.get::<_, Option<i64>>(3)?.unwrap_or(0),
                uncached_tokens: row.get::<_, Option<i64>>(4)?.unwrap_or(0),
                unknown_cache_tokens: row.get::<_, Option<i64>>(5)?.unwrap_or(0),
                known_cache_prompt_tokens: row.get::<_, Option<i64>>(6)?.unwrap_or(0),
                completion_tokens: row.get::<_, Option<i64>>(7)?.unwrap_or(0),
                dec_tok_sum: row.get::<_, Option<i64>>(8)?.unwrap_or(0),
                dec_s_sum: row.get::<_, Option<f64>>(9)?.unwrap_or(0.0),
                pre_tok_sum: row.get::<_, Option<i64>>(10)?.unwrap_or(0),
                pre_s_sum: row.get::<_, Option<f64>>(11)?.unwrap_or(0.0),
                bytes_in: row.get::<_, Option<i64>>(12)?.unwrap_or(0),
                bytes_out: row.get::<_, Option<i64>>(13)?.unwrap_or(0),
                attributed_active_wh_raw: row.get::<_, Option<f64>>(14)?.unwrap_or(0.0),
                attributed_requests: row.get::<_, Option<i64>>(15)?.unwrap_or(0),
                ttft_count: row.get::<_, Option<i64>>(16)?.unwrap_or(0),
                incomplete_prompt_requests: row.get::<_, Option<i64>>(17)?.unwrap_or(0),
            })
        })
        .map_err(|e| format!("stats summary query error: {e}"))?;
    let SummaryRaw {
        requests,
        errors,
        prompt_tokens,
        cached_tokens,
        uncached_tokens,
        unknown_cache_tokens,
        known_cache_prompt_tokens,
        completion_tokens,
        dec_tok_sum,
        dec_s_sum,
        pre_tok_sum,
        pre_s_sum,
        bytes_in,
        bytes_out,
        attributed_active_wh_raw,
        attributed_requests,
        ttft_count,
        incomplete_prompt_requests,
    } = raw;

    let ttft_p50_ms = query_percentile(conn, &where_sql, &params_vec, ttft_count, 0.50)?;
    let ttft_p90_ms = query_percentile(conn, &where_sql, &params_vec, ttft_count, 0.90)?;

    // 2. Cluster power totals over the same window (prorating any partial boundary minute)
    let power_window: Option<(i64, f64)> = since.map(|s| {
        let pmin = (s.floor() as i64).div_euclid(60) * 60;
        let frac = (((pmin + 60) as f64 - s) / 60.0).clamp(0.0, 1.0);
        (pmin, frac)
    });
    let (cluster_total_wh, cluster_active_wh, cluster_idle_wh, power_measured_s, power_nodes_count): (
        f64,
        f64,
        f64,
        f64,
        i64,
    ) = match power_window {
        Some((pmin, frac)) => conn
            .query_row(
                "SELECT
                    COALESCE(SUM(CASE WHEN minute_ts = ?1 THEN total_wh * ?2 ELSE total_wh END), 0.0),
                    COALESCE(SUM(CASE WHEN minute_ts = ?1 THEN active_wh * ?2 ELSE active_wh END), 0.0),
                    COALESCE(SUM(CASE WHEN minute_ts = ?1 THEN idle_wh * ?2 ELSE idle_wh END), 0.0),
                    COALESCE(SUM(CASE WHEN minute_ts = ?1 THEN measured_s * ?2 ELSE measured_s END), 0.0),
                    COUNT(DISTINCT node)
                 FROM power_minutes WHERE minute_ts >= ?1",
                params![pmin, frac],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .map_err(|e| format!("power summary query error: {e}"))?,
        None => conn
            .query_row(
                "SELECT
                    COALESCE(SUM(total_wh), 0.0),
                    COALESCE(SUM(active_wh), 0.0),
                    COALESCE(SUM(idle_wh), 0.0),
                    COALESCE(SUM(measured_s), 0.0),
                    COUNT(DISTINCT node)
                 FROM power_minutes",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .map_err(|e| format!("power summary query error: {e}"))?,
    };

    let has_cluster_power = power_measured_s > 0.0;
    let attributed_active_wh = if attributed_requests > 0 {
        Some(attributed_active_wh_raw)
    } else {
        None
    };

    let total_tokens = prompt_tokens + completion_tokens;
    let is_filtered = q.model.is_some()
        || q.model_missing
        || q.swarm.is_some()
        || q.member.is_some()
        || q.member_missing
        || q.session.is_some();

    let effective_wh_for_rate = if is_filtered {
        attributed_active_wh
    } else if has_cluster_power {
        Some(cluster_total_wh)
    } else {
        attributed_active_wh
    };
    let wh_per_mtok = match (effective_wh_for_rate, total_tokens > 0) {
        (Some(wh), true) => Some(wh * 1_000_000.0 / (total_tokens as f64)),
        _ => None,
    };
    let cluster_est_usd = if has_cluster_power {
        Some((cluster_total_wh / 1000.0) * electricity_usd_per_kwh)
    } else {
        None
    };
    let attributed_est_usd = attributed_active_wh
        .map(|wh| (wh / 1000.0) * electricity_usd_per_kwh);

    // 3. Time-series buckets (request tokens + power overlay)
    let series = query_time_series(
        conn,
        &where_sql,
        &params_vec,
        since,
        now,
        span_s,
        bucket_s,
        power_window,
    )?;

    // 4. Breakdown by model
    let by_model = query_by_model(conn, &where_sql, &params_vec, electricity_usd_per_kwh)?;

    // 5. Breakdown by swarm (+ nested member seats)
    let by_swarm = query_by_swarm(conn, &where_sql, &params_vec, electricity_usd_per_kwh)?;

    // 6. Breakdown by session
    let by_session = query_by_session(conn, &where_sql, &params_vec, electricity_usd_per_kwh)?;

    // 7. Filter options (scoped only by time window so user can switch filters freely)
    let filter_options = query_filter_options(conn, since)?;

    let cache_hit_rate = if known_cache_prompt_tokens > 0 {
        Some(cached_tokens as f64 / known_cache_prompt_tokens as f64)
    } else {
        None
    };
    let decode_tps = if dec_s_sum > 0.0 && dec_tok_sum > 0 {
        Some(dec_tok_sum as f64 / dec_s_sum)
    } else {
        None
    };
    let prefill_tps = if pre_s_sum > 0.0 && pre_tok_sum > 0 {
        Some(pre_tok_sum as f64 / pre_s_sum)
    } else {
        None
    };
    let error_rate = if requests > 0 {
        errors as f64 / requests as f64
    } else {
        0.0
    };

    Ok(json!({
        "now": now,
        "window": q.window.as_str(),
        "since": since,
        "bucket_s": bucket_s,
        "filtered": is_filtered,
        "filters": {
            "model": q.model,
            "model_missing": q.model_missing,
            "swarm": q.swarm,
            "member": q.member,
            "member_missing": q.member_missing,
            "session": q.session,
        },
        "electricity_usd_per_kwh": electricity_usd_per_kwh,
        "coverage": {
            "first_request_ts": first_request_ts,
            "first_power_ts": first_power_ts,
            "power_measured_s": power_measured_s,
            "power_nodes": power_nodes_count,
            "total_requests_in_db": total_requests_in_db,
            "write_errors": write_errors,
            "dropped_writes": dropped_writes,
        },
        "summary": {
            "requests": requests,
            "errors": errors,
            "error_rate": error_rate,
            "prompt_tokens": prompt_tokens,
            "prompt_tokens_complete": incomplete_prompt_requests == 0,
            "incomplete_prompt_requests": incomplete_prompt_requests,
            "cached_tokens": cached_tokens,
            "uncached_tokens": uncached_tokens,
            "unknown_cache_tokens": unknown_cache_tokens,
            "known_cache_prompt_tokens": known_cache_prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total_tokens,
            "cache_hit_rate": cache_hit_rate,
            "decode_tps": decode_tps,
            "prefill_tps": prefill_tps,
            "ttft_p50_ms": ttft_p50_ms,
            "ttft_p90_ms": ttft_p90_ms,
            "bytes_in": bytes_in,
            "bytes_out": bytes_out,
            "cluster_total_wh": if has_cluster_power { Some(cluster_total_wh) } else { None },
            "cluster_active_wh": if has_cluster_power { Some(cluster_active_wh) } else { None },
            "cluster_idle_wh": if has_cluster_power { Some(cluster_idle_wh) } else { None },
            "attributed_active_wh": attributed_active_wh,
            "attributed_requests": attributed_requests,
            "wh_per_mtok": wh_per_mtok,
            "cluster_est_usd": cluster_est_usd,
            "attributed_est_usd": attributed_est_usd,
        },
        "series": series,
        "by_model": by_model,
        "by_swarm": by_swarm,
        "by_session": by_session,
        "filter_options": filter_options,
    }))
}

fn query_percentile(
    conn: &Connection,
    where_sql: &str,
    params_vec: &[&dyn ToSql],
    count: i64,
    q: f64,
) -> Result<Option<f64>, String> {
    if count <= 0 {
        return Ok(None);
    }
    let offset = (((count - 1) as f64) * q).round() as i64;
    let sql = format!(
        "SELECT ttft_ms FROM requests
         WHERE {where_sql} AND ttft_ms IS NOT NULL
         ORDER BY ttft_ms ASC
         LIMIT 1 OFFSET {offset}"
    );
    conn.query_row(&sql, params_vec, |row| row.get(0))
        .optional()
        .map_err(|e| format!("percentile query error: {e}"))
}

#[derive(Default)]
struct SeriesBucket {
    requests: i64,
    errors: i64,
    cached_tokens: i64,
    uncached_tokens: i64,
    unknown_cache_tokens: i64,
    completion_tokens: i64,
    attributed_active_wh: f64,
    attributed_count: i64,
    cluster_active_wh: f64,
    cluster_idle_wh: f64,
    has_cluster_power: bool,
    watts_ws: f64,
    measured_s: f64,
    watts_unknown: bool,
}

#[allow(clippy::too_many_arguments)]
fn query_time_series(
    conn: &Connection,
    where_sql: &str,
    params_vec: &[&dyn ToSql],
    since: Option<f64>,
    now: f64,
    span_s: f64,
    bucket_s: i64,
    power_window: Option<(i64, f64)>,
) -> Result<Vec<Value>, String> {
    let start_ts = since.unwrap_or(now - span_s);
    let start_bucket = (start_ts.floor() as i64).div_euclid(bucket_s) * bucket_s;
    let end_bucket = (now.floor() as i64).div_euclid(bucket_s) * bucket_s;

    let mut buckets: BTreeMap<i64, SeriesBucket> = BTreeMap::new();
    let mut b = start_bucket;
    let mut safety = 0;
    while b <= end_bucket && safety < 400 {
        buckets.insert(b, SeriesBucket::default());
        b += bucket_s;
        safety += 1;
    }

    let req_sql = format!(
        "SELECT
            CAST(ts_end / {bucket_s} AS INTEGER) * {bucket_s} AS bkt,
            COUNT(*),
            SUM(CASE WHEN is_error != 0 THEN 1 ELSE 0 END),
            SUM(CASE WHEN prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MIN(cached_tokens, prompt_tokens) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MAX(prompt_tokens - cached_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens IS NOT NULL AND cached_tokens IS NULL THEN prompt_tokens ELSE 0 END),
            SUM(COALESCE(completion_tokens, 0)),
            SUM(COALESCE(active_wh, 0.0)),
            SUM(CASE WHEN active_wh IS NOT NULL THEN 1 ELSE 0 END)
         FROM requests
         WHERE {where_sql}
         GROUP BY bkt"
    );
    let mut stmt = conn
        .prepare(&req_sql)
        .map_err(|e| format!("series query prepare error: {e}"))?;
    let rows = stmt
        .query_map(params_vec, |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<i64>>(1)?.unwrap_or(0),
                row.get::<_, Option<i64>>(2)?.unwrap_or(0),
                row.get::<_, Option<i64>>(3)?.unwrap_or(0),
                row.get::<_, Option<i64>>(4)?.unwrap_or(0),
                row.get::<_, Option<i64>>(5)?.unwrap_or(0),
                row.get::<_, Option<i64>>(6)?.unwrap_or(0),
                row.get::<_, Option<f64>>(7)?.unwrap_or(0.0),
                row.get::<_, Option<i64>>(8)?.unwrap_or(0),
            ))
        })
        .map_err(|e| format!("series query error: {e}"))?;

    for row in rows {
        let (bkt, reqs, errs, cached, uncached, unk_cache, comp, attr_wh, attr_cnt) =
            row.map_err(|e| format!("series row error: {e}"))?;
        if let Some(entry) = buckets.get_mut(&bkt) {
            entry.requests += reqs;
            entry.errors += errs;
            entry.cached_tokens += cached;
            entry.uncached_tokens += uncached;
            entry.unknown_cache_tokens += unk_cache;
            entry.completion_tokens += comp;
            entry.attributed_active_wh += attr_wh;
            entry.attributed_count += attr_cnt;
        }
    }

    // Power series overlay (prorating any boundary minute for bucket_s >= 60).
    // Cluster average watts divides summed node watt-seconds by exact cluster-level tick coverage
    // (`power_minute_coverage.measured_s`). For legacy multi-node partial minutes lacking a
    // coverage row, `avg_watts` is returned as NULL rather than guessing staggered vs overlapping.
    let mut minute_watts: HashMap<i64, (f64, f64, f64, Option<f64>)> = HashMap::new();
    let power_sql = if power_window.is_some() {
        "SELECT pm.minute_ts, SUM(pm.active_wh), SUM(pm.idle_wh), SUM(pm.watts_sum),
                CASE
                    WHEN c.measured_s IS NOT NULL THEN c.measured_s
                    WHEN COUNT(*) = 1 THEN MAX(pm.measured_s)
                    WHEN MIN(pm.measured_s) >= 59.5 THEN MAX(pm.measured_s)
                    ELSE NULL
                END
         FROM power_minutes pm
         LEFT JOIN power_minute_coverage c ON c.minute_ts = pm.minute_ts
         WHERE pm.minute_ts >= ?1
         GROUP BY pm.minute_ts"
    } else {
        "SELECT pm.minute_ts, SUM(pm.active_wh), SUM(pm.idle_wh), SUM(pm.watts_sum),
                CASE
                    WHEN c.measured_s IS NOT NULL THEN c.measured_s
                    WHEN COUNT(*) = 1 THEN MAX(pm.measured_s)
                    WHEN MIN(pm.measured_s) >= 59.5 THEN MAX(pm.measured_s)
                    ELSE NULL
                END
         FROM power_minutes pm
         LEFT JOIN power_minute_coverage c ON c.minute_ts = pm.minute_ts
         GROUP BY pm.minute_ts"
    };
    let mut pstmt = conn
        .prepare(power_sql)
        .map_err(|e| format!("power series prepare error: {e}"))?;
    let mut collect_power = |minute_ts: i64, act_wh: f64, idle_wh: f64, wsum: f64, cov_s: Option<f64>| {
        if bucket_s >= 60 {
            let scale = match power_window {
                Some((pmin, frac)) if minute_ts == pmin => frac,
                _ => 1.0,
            };
            let bkt = minute_ts.div_euclid(bucket_s) * bucket_s;
            if let Some(entry) = buckets.get_mut(&bkt) {
                entry.cluster_active_wh += act_wh * scale;
                entry.cluster_idle_wh += idle_wh * scale;
                entry.has_cluster_power = true;
                match cov_s {
                    Some(c) => {
                        entry.watts_ws += wsum * scale;
                        entry.measured_s += (c * scale).clamp(0.0, 60.0);
                    }
                    None => {
                        entry.watts_unknown = true;
                    }
                }
            }
        } else {
            let clamped = cov_s.map(|c| c.clamp(0.0, 60.0));
            minute_watts.insert(minute_ts, (act_wh, idle_wh, wsum, clamped));
        }
    };
    if let Some((pmin, _)) = power_window {
        let prows = pstmt
            .query_map(params![pmin], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, f64>(1)?,
                    r.get::<_, f64>(2)?,
                    r.get::<_, f64>(3)?,
                    r.get::<_, Option<f64>>(4)?,
                ))
            })
            .map_err(|e| format!("power series error: {e}"))?;
        for r in prows {
            let (m, a, i, w, s) = r.map_err(|e| format!("power row error: {e}"))?;
            collect_power(m, a, i, w, s);
        }
    } else {
        let prows = pstmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, f64>(1)?,
                    r.get::<_, f64>(2)?,
                    r.get::<_, f64>(3)?,
                    r.get::<_, Option<f64>>(4)?,
                ))
            })
            .map_err(|e| format!("power series error: {e}"))?;
        for r in prows {
            let (m, a, i, w, s) = r.map_err(|e| format!("power row error: {e}"))?;
            collect_power(m, a, i, w, s);
        }
    }

    if bucket_s < 60 && !minute_watts.is_empty() {
        let scale = (bucket_s as f64) / 60.0;
        for (&bkt, entry) in buckets.iter_mut() {
            let m = bkt.div_euclid(60) * 60;
            if let Some(&(act_wh, idle_wh, wsum, meas_s_opt)) = minute_watts.get(&m) {
                entry.cluster_active_wh = act_wh * scale;
                entry.cluster_idle_wh = idle_wh * scale;
                entry.has_cluster_power = true;
                match meas_s_opt {
                    Some(meas_s) => {
                        entry.watts_ws = wsum * scale;
                        entry.measured_s = meas_s * scale;
                    }
                    None => {
                        entry.watts_unknown = true;
                    }
                }
            }
        }
    }

    let out = buckets
        .into_iter()
        .map(|(ts, b)| {
            let avg_watts = if !b.watts_unknown && b.measured_s > 0.0 {
                Some(b.watts_ws / b.measured_s)
            } else {
                None
            };
            let has_cluster_power = b.has_cluster_power;
            json!({
                "ts": ts,
                "requests": b.requests,
                "errors": b.errors,
                "cached_tokens": b.cached_tokens,
                "uncached_tokens": b.uncached_tokens,
                "unknown_cache_tokens": b.unknown_cache_tokens,
                "completion_tokens": b.completion_tokens,
                "attributed_active_wh": if b.attributed_count > 0 { Some(b.attributed_active_wh) } else { None },
                "cluster_active_wh": if has_cluster_power { Some(b.cluster_active_wh) } else { None },
                "cluster_idle_wh": if has_cluster_power { Some(b.cluster_idle_wh) } else { None },
                "avg_watts": avg_watts,
            })
        })
        .collect();
    Ok(out)
}

fn query_by_model(
    conn: &Connection,
    where_sql: &str,
    params_vec: &[&dyn ToSql],
    rate: f64,
) -> Result<Vec<Value>, String> {
    let sql = format!(
        "SELECT
            model,
            COUNT(*),
            SUM(CASE WHEN is_error != 0 THEN 1 ELSE 0 END),
            SUM(COALESCE(prompt_tokens, 0)),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MIN(cached_tokens, prompt_tokens) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MAX(prompt_tokens - cached_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens IS NOT NULL AND (cached_tokens IS NULL OR prompt_tokens_incomplete != 0) THEN prompt_tokens ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN prompt_tokens ELSE 0 END),
            SUM(COALESCE(completion_tokens, 0)),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN completion_tokens ELSE 0 END),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN (dur_ms - ttft_ms) / 1000.0 ELSE 0.0 END),
            SUM(COALESCE(active_wh, 0.0)),
            SUM(CASE WHEN active_wh IS NOT NULL THEN 1 ELSE 0 END),
            MAX(ts_end)
         FROM requests
         WHERE {where_sql}
         GROUP BY model
         ORDER BY (SUM(COALESCE(prompt_tokens, 0)) + SUM(COALESCE(completion_tokens, 0))) DESC, COUNT(*) DESC
         LIMIT 100"
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| format!("by_model prepare error: {e}"))?;
    let rows = stmt
        .query_map(params_vec, |row| {
            let model: Option<String> = row.get(0)?;
            let reqs: i64 = row.get::<_, Option<i64>>(1)?.unwrap_or(0);
            let errs: i64 = row.get::<_, Option<i64>>(2)?.unwrap_or(0);
            let prompt: i64 = row.get::<_, Option<i64>>(3)?.unwrap_or(0);
            let cached: i64 = row.get::<_, Option<i64>>(4)?.unwrap_or(0);
            let uncached: i64 = row.get::<_, Option<i64>>(5)?.unwrap_or(0);
            let unknown_cache: i64 = row.get::<_, Option<i64>>(6)?.unwrap_or(0);
            let known_prompt: i64 = row.get::<_, Option<i64>>(7)?.unwrap_or(0);
            let comp: i64 = row.get::<_, Option<i64>>(8)?.unwrap_or(0);
            let dec_tok: i64 = row.get::<_, Option<i64>>(9)?.unwrap_or(0);
            let dec_s: f64 = row.get::<_, Option<f64>>(10)?.unwrap_or(0.0);
            let wh_raw: f64 = row.get::<_, Option<f64>>(11)?.unwrap_or(0.0);
            let wh_cnt: i64 = row.get::<_, Option<i64>>(12)?.unwrap_or(0);
            let last_ts: f64 = row.get::<_, Option<f64>>(13)?.unwrap_or(0.0);
            let wh = if wh_cnt > 0 { Some(wh_raw) } else { None };
            Ok(json!({
                "model": model,
                "requests": reqs,
                "errors": errs,
                "prompt_tokens": prompt,
                "cached_tokens": cached,
                "uncached_tokens": uncached,
                "unknown_cache_tokens": unknown_cache,
                "completion_tokens": comp,
                "total_tokens": prompt + comp,
                "cache_hit_rate": if known_prompt > 0 { Some(cached as f64 / known_prompt as f64) } else { None },
                "decode_tps": if dec_s > 0.0 && dec_tok > 0 { Some(dec_tok as f64 / dec_s) } else { None },
                "attributed_active_wh": wh,
                "est_usd": wh.map(|w| (w / 1000.0) * rate),
                "last_ts": last_ts,
            }))
        })
        .map_err(|e| format!("by_model query error: {e}"))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("by_model row error: {e}"))
}

fn query_by_swarm(
    conn: &Connection,
    where_sql: &str,
    params_vec: &[&dyn ToSql],
    rate: f64,
) -> Result<Vec<Value>, String> {
    let member_sql = format!(
        "SELECT
            swarm,
            member,
            COUNT(*),
            SUM(CASE WHEN is_error != 0 THEN 1 ELSE 0 END),
            SUM(COALESCE(prompt_tokens, 0)),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MIN(cached_tokens, prompt_tokens) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MAX(prompt_tokens - cached_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens IS NOT NULL AND (cached_tokens IS NULL OR prompt_tokens_incomplete != 0) THEN prompt_tokens ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN prompt_tokens ELSE 0 END),
            SUM(COALESCE(completion_tokens, 0)),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN completion_tokens ELSE 0 END),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN (dur_ms - ttft_ms) / 1000.0 ELSE 0.0 END),
            SUM(COALESCE(active_wh, 0.0)),
            SUM(CASE WHEN active_wh IS NOT NULL THEN 1 ELSE 0 END),
            MIN(ts_start),
            MAX(ts_end),
            COUNT(DISTINCT COALESCE(session_id, sticky_key))
         FROM requests
         WHERE {where_sql} AND swarm IS NOT NULL
         GROUP BY swarm, member
         ORDER BY (SUM(COALESCE(prompt_tokens, 0)) + SUM(COALESCE(completion_tokens, 0))) DESC"
    );

    let mut members_by_swarm: HashMap<String, Vec<Value>> = HashMap::new();
    {
        let mut stmt = conn
            .prepare(&member_sql)
            .map_err(|e| format!("by_swarm member prepare error: {e}"))?;
        let rows = stmt
            .query_map(params_vec, |row| {
                let sw: String = row.get(0)?;
                let mbr: Option<String> = row.get(1)?;
                let reqs: i64 = row.get::<_, Option<i64>>(2)?.unwrap_or(0);
                let errs: i64 = row.get::<_, Option<i64>>(3)?.unwrap_or(0);
                let prompt: i64 = row.get::<_, Option<i64>>(4)?.unwrap_or(0);
                let cached: i64 = row.get::<_, Option<i64>>(5)?.unwrap_or(0);
                let uncached: i64 = row.get::<_, Option<i64>>(6)?.unwrap_or(0);
                let unknown_cache: i64 = row.get::<_, Option<i64>>(7)?.unwrap_or(0);
                let known_prompt: i64 = row.get::<_, Option<i64>>(8)?.unwrap_or(0);
                let comp: i64 = row.get::<_, Option<i64>>(9)?.unwrap_or(0);
                let dec_tok: i64 = row.get::<_, Option<i64>>(10)?.unwrap_or(0);
                let dec_s: f64 = row.get::<_, Option<f64>>(11)?.unwrap_or(0.0);
                let wh_raw: f64 = row.get::<_, Option<f64>>(12)?.unwrap_or(0.0);
                let wh_cnt: i64 = row.get::<_, Option<i64>>(13)?.unwrap_or(0);
                let first_ts: f64 = row.get::<_, Option<f64>>(14)?.unwrap_or(0.0);
                let last_ts: f64 = row.get::<_, Option<f64>>(15)?.unwrap_or(0.0);
                let sessions_cnt: i64 = row.get::<_, Option<i64>>(16)?.unwrap_or(0);
                let wh = if wh_cnt > 0 { Some(wh_raw) } else { None };
                Ok((
                    sw,
                    json!({
                        "member": mbr,
                        "sessions_count": sessions_cnt,
                        "requests": reqs,
                        "errors": errs,
                        "prompt_tokens": prompt,
                        "cached_tokens": cached,
                        "uncached_tokens": uncached,
                        "unknown_cache_tokens": unknown_cache,
                        "completion_tokens": comp,
                        "total_tokens": prompt + comp,
                        "cache_hit_rate": if known_prompt > 0 { Some(cached as f64 / known_prompt as f64) } else { None },
                        "decode_tps": if dec_s > 0.0 && dec_tok > 0 { Some(dec_tok as f64 / dec_s) } else { None },
                        "attributed_active_wh": wh,
                        "est_usd": wh.map(|w| (w / 1000.0) * rate),
                        "first_ts": first_ts,
                        "last_ts": last_ts,
                    }),
                ))
            })
            .map_err(|e| format!("by_swarm member query error: {e}"))?;
        for r in rows {
            let (sw, val) = r.map_err(|e| format!("by_swarm member row error: {e}"))?;
            members_by_swarm.entry(sw).or_default().push(val);
        }
    }

    let sql = format!(
        "SELECT
            swarm,
            GROUP_CONCAT(DISTINCT model),
            COUNT(DISTINCT member),
            COUNT(DISTINCT COALESCE(session_id, sticky_key)),
            COUNT(*),
            SUM(CASE WHEN is_error != 0 THEN 1 ELSE 0 END),
            SUM(COALESCE(prompt_tokens, 0)),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MIN(cached_tokens, prompt_tokens) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MAX(prompt_tokens - cached_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens IS NOT NULL AND (cached_tokens IS NULL OR prompt_tokens_incomplete != 0) THEN prompt_tokens ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN prompt_tokens ELSE 0 END),
            SUM(COALESCE(completion_tokens, 0)),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN completion_tokens ELSE 0 END),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN (dur_ms - ttft_ms) / 1000.0 ELSE 0.0 END),
            SUM(COALESCE(active_wh, 0.0)),
            SUM(CASE WHEN active_wh IS NOT NULL THEN 1 ELSE 0 END),
            MIN(ts_start),
            MAX(ts_end)
         FROM requests
         WHERE {where_sql} AND swarm IS NOT NULL
         GROUP BY swarm
         ORDER BY (SUM(COALESCE(prompt_tokens, 0)) + SUM(COALESCE(completion_tokens, 0))) DESC, COUNT(*) DESC
         LIMIT 100"
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| format!("by_swarm prepare error: {e}"))?;
    let rows = stmt
        .query_map(params_vec, |row| {
            let sw: String = row.get(0)?;
            let models_csv: Option<String> = row.get(1)?;
            let members_cnt: i64 = row.get::<_, Option<i64>>(2)?.unwrap_or(0);
            let sessions_cnt: i64 = row.get::<_, Option<i64>>(3)?.unwrap_or(0);
            let reqs: i64 = row.get::<_, Option<i64>>(4)?.unwrap_or(0);
            let errs: i64 = row.get::<_, Option<i64>>(5)?.unwrap_or(0);
            let prompt: i64 = row.get::<_, Option<i64>>(6)?.unwrap_or(0);
            let cached: i64 = row.get::<_, Option<i64>>(7)?.unwrap_or(0);
            let uncached: i64 = row.get::<_, Option<i64>>(8)?.unwrap_or(0);
            let unknown_cache: i64 = row.get::<_, Option<i64>>(9)?.unwrap_or(0);
            let known_prompt: i64 = row.get::<_, Option<i64>>(10)?.unwrap_or(0);
            let comp: i64 = row.get::<_, Option<i64>>(11)?.unwrap_or(0);
            let dec_tok: i64 = row.get::<_, Option<i64>>(12)?.unwrap_or(0);
            let dec_s: f64 = row.get::<_, Option<f64>>(13)?.unwrap_or(0.0);
            let wh_raw: f64 = row.get::<_, Option<f64>>(14)?.unwrap_or(0.0);
            let wh_cnt: i64 = row.get::<_, Option<i64>>(15)?.unwrap_or(0);
            let first_ts: f64 = row.get::<_, Option<f64>>(16)?.unwrap_or(0.0);
            let last_ts: f64 = row.get::<_, Option<f64>>(17)?.unwrap_or(0.0);
            let wh = if wh_cnt > 0 { Some(wh_raw) } else { None };
            let models: Vec<String> = models_csv
                .unwrap_or_default()
                .split(',')
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect();
            let members = members_by_swarm.remove(&sw).unwrap_or_default();
            Ok(json!({
                "swarm": sw,
                "models": models,
                "members_count": members_cnt,
                "sessions_count": sessions_cnt,
                "requests": reqs,
                "errors": errs,
                "prompt_tokens": prompt,
                "cached_tokens": cached,
                "uncached_tokens": uncached,
                "unknown_cache_tokens": unknown_cache,
                "completion_tokens": comp,
                "total_tokens": prompt + comp,
                "cache_hit_rate": if known_prompt > 0 { Some(cached as f64 / known_prompt as f64) } else { None },
                "decode_tps": if dec_s > 0.0 && dec_tok > 0 { Some(dec_tok as f64 / dec_s) } else { None },
                "attributed_active_wh": wh,
                "est_usd": wh.map(|w| (w / 1000.0) * rate),
                "first_ts": first_ts,
                "last_ts": last_ts,
                "members": members,
            }))
        })
        .map_err(|e| format!("by_swarm query error: {e}"))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("by_swarm row error: {e}"))
}

fn query_by_session(
    conn: &Connection,
    where_sql: &str,
    params_vec: &[&dyn ToSql],
    rate: f64,
) -> Result<Vec<Value>, String> {
    let sql = format!(
        "SELECT
            COALESCE(session_id, sticky_key) AS sid,
            MAX(swarm),
            MAX(member),
            MAX(model),
            MAX(ua),
            COUNT(*),
            SUM(CASE WHEN is_error != 0 THEN 1 ELSE 0 END),
            SUM(COALESCE(prompt_tokens, 0)),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MIN(cached_tokens, prompt_tokens) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MAX(prompt_tokens - cached_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens IS NOT NULL AND (cached_tokens IS NULL OR prompt_tokens_incomplete != 0) THEN prompt_tokens ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN prompt_tokens ELSE 0 END),
            SUM(COALESCE(completion_tokens, 0)),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN completion_tokens ELSE 0 END),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN (dur_ms - ttft_ms) / 1000.0 ELSE 0.0 END),
            SUM(COALESCE(active_wh, 0.0)),
            SUM(CASE WHEN active_wh IS NOT NULL THEN 1 ELSE 0 END),
            MIN(ts_start),
            MAX(ts_end)
         FROM requests
         WHERE {where_sql} AND COALESCE(session_id, sticky_key) IS NOT NULL
         GROUP BY sid
         ORDER BY (SUM(COALESCE(prompt_tokens, 0)) + SUM(COALESCE(completion_tokens, 0))) DESC, MAX(ts_end) DESC
         LIMIT 200"
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| format!("by_session prepare error: {e}"))?;
    let rows = stmt
        .query_map(params_vec, |row| {
            let sid: String = row.get(0)?;
            let swarm: Option<String> = row.get(1)?;
            let member: Option<String> = row.get(2)?;
            let model: Option<String> = row.get(3)?;
            let ua: Option<String> = row.get(4)?;
            let reqs: i64 = row.get::<_, Option<i64>>(5)?.unwrap_or(0);
            let errs: i64 = row.get::<_, Option<i64>>(6)?.unwrap_or(0);
            let prompt: i64 = row.get::<_, Option<i64>>(7)?.unwrap_or(0);
            let cached: i64 = row.get::<_, Option<i64>>(8)?.unwrap_or(0);
            let uncached: i64 = row.get::<_, Option<i64>>(9)?.unwrap_or(0);
            let unknown_cache: i64 = row.get::<_, Option<i64>>(10)?.unwrap_or(0);
            let known_prompt: i64 = row.get::<_, Option<i64>>(11)?.unwrap_or(0);
            let comp: i64 = row.get::<_, Option<i64>>(12)?.unwrap_or(0);
            let dec_tok: i64 = row.get::<_, Option<i64>>(13)?.unwrap_or(0);
            let dec_s: f64 = row.get::<_, Option<f64>>(14)?.unwrap_or(0.0);
            let wh_raw: f64 = row.get::<_, Option<f64>>(15)?.unwrap_or(0.0);
            let wh_cnt: i64 = row.get::<_, Option<i64>>(16)?.unwrap_or(0);
            let first_ts: f64 = row.get::<_, Option<f64>>(17)?.unwrap_or(0.0);
            let last_ts: f64 = row.get::<_, Option<f64>>(18)?.unwrap_or(0.0);
            let wh = if wh_cnt > 0 { Some(wh_raw) } else { None };
            Ok(json!({
                "session_id": sid,
                "swarm": swarm,
                "member": member,
                "model": model,
                "ua": ua,
                "requests": reqs,
                "errors": errs,
                "prompt_tokens": prompt,
                "cached_tokens": cached,
                "uncached_tokens": uncached,
                "unknown_cache_tokens": unknown_cache,
                "completion_tokens": comp,
                "total_tokens": prompt + comp,
                "cache_hit_rate": if known_prompt > 0 { Some(cached as f64 / known_prompt as f64) } else { None },
                "decode_tps": if dec_s > 0.0 && dec_tok > 0 { Some(dec_tok as f64 / dec_s) } else { None },
                "attributed_active_wh": wh,
                "est_usd": wh.map(|w| (w / 1000.0) * rate),
                "first_ts": first_ts,
                "last_ts": last_ts,
            }))
        })
        .map_err(|e| format!("by_session query error: {e}"))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("by_session row error: {e}"))
}

fn query_filter_options(conn: &Connection, since: Option<f64>) -> Result<Value, String> {
    let base = SqlFilter::build(since, None, false, None, None, false, None);
    let where_sql = base.where_sql();
    let params_vec = base.as_params();

    let models: Vec<Option<String>> = {
        let sql = format!(
            "SELECT model
             FROM requests WHERE {where_sql}
             GROUP BY model ORDER BY COUNT(*) DESC LIMIT 100"
        );
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| format!("filter models prepare error: {e}"))?;
        let rows = stmt
            .query_map(params_vec.as_slice(), |r| r.get::<_, Option<String>>(0))
            .map_err(|e| format!("filter models query error: {e}"))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("filter models row error: {e}"))?
    };

    let swarms: Vec<String> = {
        let sql = format!(
            "SELECT swarm FROM requests
             WHERE {where_sql} AND swarm IS NOT NULL
             GROUP BY swarm ORDER BY MAX(ts_end) DESC LIMIT 100"
        );
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| format!("filter swarms prepare error: {e}"))?;
        let rows = stmt
            .query_map(params_vec.as_slice(), |r| r.get::<_, String>(0))
            .map_err(|e| format!("filter swarms query error: {e}"))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("filter swarms row error: {e}"))?
    };

    let sessions: Vec<Value> = {
        let sql = format!(
            "SELECT
                COALESCE(session_id, sticky_key) AS sid,
                MAX(swarm),
                MAX(member),
                MAX(ua),
                COUNT(*)
             FROM requests
             WHERE {where_sql} AND COALESCE(session_id, sticky_key) IS NOT NULL
             GROUP BY sid
             ORDER BY MAX(ts_end) DESC
             LIMIT 100"
        );
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| format!("filter sessions prepare error: {e}"))?;
        let rows = stmt
            .query_map(params_vec.as_slice(), |r| {
                Ok(json!({
                    "session_id": r.get::<_, String>(0)?,
                    "swarm": r.get::<_, Option<String>>(1)?,
                    "member": r.get::<_, Option<String>>(2)?,
                    "ua": r.get::<_, Option<String>>(3)?,
                    "requests": r.get::<_, i64>(4)?,
                }))
            })
            .map_err(|e| format!("filter sessions query error: {e}"))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("filter sessions row error: {e}"))?
    };

    Ok(json!({
        "models": models,
        "swarms": swarms,
        "sessions": sessions,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[allow(clippy::too_many_arguments)]
    fn sample_row(id: &str, ts_end: f64, model: Option<&str>, swarm: Option<&str>, member: Option<&str>, session: Option<&str>, prompt: u64, cached: Option<u64>, comp: u64, active_wh: Option<f64>) -> RequestStatsRow {
        RequestStatsRow {
            id: id.to_string(),
            ts_start: ts_end - 2.0,
            ts_end,
            method: "POST".to_string(),
            path: "/v1/chat/completions".to_string(),
            model: model.map(String::from),
            swarm: swarm.map(String::from),
            member: member.map(String::from),
            session_id: session.map(String::from),
            sticky_key: session.map(String::from),
            ua: Some("omp/19.4.9".to_string()),
            group_name: Some("S1".to_string()),
            mode: Some("tp1".to_string()),
            status: Some(200),
            is_error: false,
            prompt_tokens: Some(prompt),
            cached_tokens: cached,
            completion_tokens: Some(comp),
            ttfb_ms: Some(50.0),
            ttft_ms: Some(200.0),
            dur_ms: Some(2200.0),
            total_ms: Some(2250.0),
            bytes_in: 1024,
            bytes_out: 2048,
            active_wh,
            prompt_tokens_incomplete: false,
            from_backfill: false,
        }
    }

    #[test]
    fn stats_store_aggregates_windows_models_swarms_sessions_and_power() {
        let store = StatsStore::open(None, 0.20).unwrap();
        let now = 1_800_000_000.0;

        // Power: 2 ticks across studio1 (200W active) and studio2 (20W idle)
        store.begin_request("r1", vec!["studio1".to_string()], now - 10.0);
        store.record_power_tick(
            now - 9.0,
            &[
                NodePowerSample { node: "studio1".to_string(), watts: 200.0, active: true },
                NodePowerSample { node: "studio2".to_string(), watts: 20.0, active: false },
            ],
        );
        store.record_power_tick(
            now - 8.0,
            &[
                NodePowerSample { node: "studio1".to_string(), watts: 240.0, active: true },
                NodePowerSample { node: "studio2".to_string(), watts: 20.0, active: false },
            ],
        );
        let r1_wh = store.finish_request_energy("r1", now - 7.5);
        assert!(r1_wh.is_some());
        let r1_wh_val = r1_wh.unwrap();
        assert!(r1_wh_val > 0.10, "expected >0.10 Wh for ~2.5s @ 200-240W, got {r1_wh_val}");

        store.record_request(sample_row(
            "r1",
            now - 7.5,
            Some("ds4.1"),
            Some("heeler-2"),
            Some("sushi-1"),
            Some("sess-a"),
            10_000,
            Some(9_000),
            200,
            Some(r1_wh_val),
        ));
        store.record_request(sample_row(
            "r2",
            now - 500.0, // outside 5m, inside 15m
            Some("qwen3"),
            Some("heeler-2"),
            Some("sushi-2"),
            Some("sess-b"),
            4_000,
            Some(2_000),
            100,
            Some(0.05),
        ));
        store.record_request(sample_row(
            "r3",
            now - 100_000.0, // outside 1d, inside 7d
            None,
            None,
            None,
            Some("sess-old"),
            5_000,
            None, // unknown cached_tokens must not distort cache_hit_rate
            50,
            None,
        ));

        // 5m window: only r1
        let rep_5m = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::M5,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now,
            })
            .unwrap();
        assert_eq!(rep_5m["summary"]["requests"], 1);
        assert_eq!(rep_5m["summary"]["prompt_tokens"], 10_000);
        assert_eq!(rep_5m["summary"]["cached_tokens"], 9_000);
        assert_eq!(rep_5m["summary"]["uncached_tokens"], 1_000);
        assert_eq!(rep_5m["summary"]["completion_tokens"], 200);
        assert!((rep_5m["summary"]["cache_hit_rate"].as_f64().unwrap() - 0.9).abs() < 1e-6);
        assert!((rep_5m["summary"]["decode_tps"].as_f64().unwrap() - 100.0).abs() < 1e-6);
        assert!(rep_5m["summary"]["cluster_active_wh"].as_f64().unwrap() > 0.0);
        assert!(rep_5m["summary"]["cluster_idle_wh"].as_f64().unwrap() > 0.0);

        // 7d window: all 3 rows, cache_hit_rate ignores r3's NULL cached_tokens -> (9000+2000)/(10000+4000)
        let rep_7d = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::D7,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now,
            })
            .unwrap();
        assert_eq!(rep_7d["summary"]["requests"], 3);
        let expected_hit = 11_000.0 / 14_000.0;
        assert!((rep_7d["summary"]["cache_hit_rate"].as_f64().unwrap() - expected_hit).abs() < 1e-6);
        assert_eq!(rep_7d["by_model"].as_array().unwrap().len(), 3);
        assert_eq!(rep_7d["by_swarm"].as_array().unwrap().len(), 1);
        assert_eq!(rep_7d["by_swarm"][0]["swarm"], "heeler-2");
        assert_eq!(rep_7d["by_swarm"][0]["members"].as_array().unwrap().len(), 2);

        // Filter by swarm + member
        let rep_member = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::D7,
                model: None,
                model_missing: false,
                swarm: Some("heeler-2".to_string()),
                member: Some("sushi-2".to_string()),
                member_missing: false,
                session: None,
                now,
            })
            .unwrap();
        assert_eq!(rep_member["summary"]["requests"], 1);
        assert_eq!(rep_member["summary"]["prompt_tokens"], 4_000);
        assert_eq!(rep_member["filtered"], true);

        // Filter by missing model (SQL NULL) and verify it does NOT collide with a literal "(unrecorded)" model
        store.record_request(sample_row(
            "r4",
            now - 10.0,
            Some("(unrecorded)"),
            None,
            None,
            Some("sess-lit"),
            1_234,
            Some(0),
            10,
            None,
        ));
        let rep_unrec = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::D7,
                model: None,
                model_missing: true,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now,
            })
            .unwrap();
        assert_eq!(rep_unrec["summary"]["requests"], 1);
        assert_eq!(rep_unrec["summary"]["prompt_tokens"], 5_000);
        assert_eq!(rep_unrec["by_model"][0]["model"], Value::Null);

        let rep_lit = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::D7,
                model: Some("(unrecorded)".to_string()),
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now,
            })
            .unwrap();
        assert_eq!(rep_lit["summary"]["requests"], 1);
        assert_eq!(rep_lit["summary"]["prompt_tokens"], 1_234);
        assert_eq!(rep_lit["by_model"][0]["model"], "(unrecorded)");

        store.shutdown();
    }

    #[test]
    fn stats_store_backfills_jsonl_idempotently_and_skips_metrics() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("requests.jsonl");
        let db_path = dir.path().join("stats.db");
        std::fs::write(
            &log_path,
            concat!(
                r#"{"ts_start":1794593907.0,"ts_end":1794593908.0,"status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/chat/completions","key":"k1","prompt_tokens":1000,"cached_tokens":800,"completion_tokens":50}"#,
                "\n",
                r#"{"id":"abc","ts_start":1794593910.0,"ts_end":1794593912.0,"status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/metrics","key":null}"#,
                "\n",
                r#"{"id":"def","ts_start":1794593920.0,"ts_end":1794593922.0,"model":"ds4.1","swarm":"room1","member":"w1","status":200,"error":false,"bytes_in":150,"bytes_out":300,"path":"/v1/chat/completions","key":"k2","prompt_tokens":2000,"cached_tokens":1500,"completion_tokens":100}"#,
                "\n"
            ),
        )
        .unwrap();

        let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
        store.schedule_backfill(&log_path);
        let rep = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::Lifetime,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: 1_795_000_000.0,
            })
            .unwrap();
        assert_eq!(rep["summary"]["requests"], 2);
        assert_eq!(rep["summary"]["prompt_tokens"], 3000);
        assert_eq!(rep["summary"]["cached_tokens"], 2300);
        assert_eq!(rep["summary"]["attributed_active_wh"], Value::Null);
        assert_eq!(rep["by_swarm"][0]["swarm"], "room1");
        store.shutdown();

        // Re-opening must not double-count on unchanged file, and MUST catch up when new rows are appended
        let store2 = StatsStore::open(Some(&db_path), 0.15).unwrap();
        store2.schedule_backfill(&log_path);
        let rep2 = store2
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::Lifetime,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: 1_795_000_000.0,
            })
            .unwrap();
        assert_eq!(rep2["summary"]["requests"], 2);
        store2.shutdown();

        // Append a new legacy Anthropic /v1/messages row and a stats_prompt_tokens row, then reopen
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().append(true).open(&log_path).unwrap();
        writeln!(
            f,
            r#"{{"id":"anth-legacy","ts_start":1794593930.0,"ts_end":1794593932.0,"model":"claude-x","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/messages","key":"k3","prompt_tokens":1000,"cached_tokens":500,"cache_creation_tokens":200,"completion_tokens":40}}"#
        )
        .unwrap();
        writeln!(
            f,
            r#"{{"id":"anth-norm","ts_start":1794593940.0,"ts_end":1794593942.0,"model":"claude-x","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/messages","key":"k3","prompt_tokens":300,"stats_prompt_tokens":1200,"cached_tokens":900,"completion_tokens":60}}"#
        )
        .unwrap();
        drop(f);

        let store3 = StatsStore::open(Some(&db_path), 0.15).unwrap();
        store3.schedule_backfill(&log_path);
        let rep3 = store3
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::Lifetime,
                model: Some("claude-x".to_string()),
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: 1_795_000_000.0,
            })
            .unwrap();
        assert_eq!(rep3["summary"]["requests"], 2);
        // anth-legacy: 1000 + 500 + 200 = 1700; anth-norm: stats_prompt_tokens = 1200 -> total 2900
        assert_eq!(rep3["summary"]["prompt_tokens"], 2900);
        assert_eq!(rep3["summary"]["cached_tokens"], 1400);
        assert_eq!(rep3["summary"]["uncached_tokens"], 1500);
        store3.shutdown();
    }

    #[test]
    fn concurrent_requests_split_node_power_proportionally() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let t0 = 1_800_000_000.0;
        store.begin_request("r1", vec!["studio1".to_string()], t0);
        store.begin_request("r2", vec!["studio1".to_string()], t0);
        store.record_power_tick(
            t0 + 1.0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0, // 0.1 Wh for 1s
                active: true,
            }],
        );
        let wh1 = store.finish_request_energy("r1", t0 + 1.0).unwrap();
        let wh2 = store.finish_request_energy("r2", t0 + 1.0).unwrap();
        assert!((wh1 - 0.05).abs() < 1e-6, "got {wh1}");
        assert!((wh2 - 0.05).abs() < 1e-6, "got {wh2}");
        store.shutdown();
    }

    #[test]
    fn partial_tick_and_sequential_concurrent_finishes_conserve_energy() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let t0 = 1_800_000_000.0;
        // Seed initial power tick at t0
        store.record_power_tick(
            t0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0, // 0.1 Wh/s
                active: false,
            }],
        );
        // Request starts 0.1s before next 1s tick -> must receive 0.1s (0.01 Wh), NOT 1.0s (0.10 Wh)
        store.begin_request("short", vec!["studio1".to_string()], t0 + 0.9);
        store.record_power_tick(
            t0 + 1.0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0,
                active: true,
            }],
        );
        let short_wh = store.finish_request_energy("short", t0 + 1.0).unwrap();
        assert!(
            (short_wh - 0.01).abs() < 1e-6,
            "0.1s request must get 0.01 Wh, got {short_wh}"
        );

        // Two concurrent requests share [t0+1.0, t0+1.5], then r2 runs solo on [t0+1.5, t0+2.0]
        // Total energy over 1.0s @ 360W = 0.10 Wh: r1 = 0.025 Wh, r2 = 0.075 Wh (sum == 0.10 Wh, never 0.15 Wh!)
        store.begin_request("r1", vec!["studio1".to_string()], t0 + 1.0);
        store.begin_request("r2", vec!["studio1".to_string()], t0 + 1.0);
        let wh1 = store.finish_request_energy("r1", t0 + 1.5).unwrap();
        let wh2 = store.finish_request_energy("r2", t0 + 2.0).unwrap();
        assert!((wh1 - 0.025).abs() < 1e-6, "r1 expected 0.025 Wh, got {wh1}");
        assert!((wh2 - 0.075).abs() < 1e-6, "r2 expected 0.075 Wh, got {wh2}");
        assert!(((wh1 + wh2) - 0.10).abs() < 1e-6, "sum expected 0.10 Wh");
        store.shutdown();
    }

    #[test]
    fn subsecond_request_between_ticks_splits_cluster_active_and_idle_energy() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let t0 = 1_800_000_000.0;
        store.record_power_tick(
            t0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0, // 0.1 Wh/s
                active: false,
            }],
        );
        // Request runs entirely between t0 and t0+1.0 (for 0.4s)
        store.begin_request("fast", vec!["studio1".to_string()], t0 + 0.2);
        let fast_wh = store.finish_request_energy("fast", t0 + 0.6).unwrap();
        assert!((fast_wh - 0.04).abs() < 1e-6, "expected 0.04 Wh, got {fast_wh}");

        // Next 1 Hz tick arrives with active=false (request already finished)
        store.record_power_tick(
            t0 + 1.0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0,
                active: false,
            }],
        );

        let rep = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::M5,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: t0 + 5.0,
            })
            .unwrap();
        let act = rep["summary"]["cluster_active_wh"].as_f64().unwrap();
        let idle = rep["summary"]["cluster_idle_wh"].as_f64().unwrap();
        assert!(
            (act - 0.04).abs() < 1e-6,
            "0.4s sub-tick request should classify 0.04 Wh as cluster active, got {act}"
        );
        assert!(
            (idle - 0.16).abs() < 1e-6,
            "remaining 1.6s (initial 1s + 0.6s) should be 0.16 Wh idle, got {idle}"
        );
        store.shutdown();
    }

    #[test]
    fn staggered_partial_node_coverage_does_not_overstate_cluster_avg_watts() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let m0 = 1_800_000_000.0; // exact minute boundary
        // First half of minute: only studio1 reports 100W for 30s
        for s in 0..30 {
            store.record_power_tick(
                m0 + s as f64 + 0.5,
                &[NodePowerSample {
                    node: "studio1".to_string(),
                    watts: 100.0,
                    active: true,
                }],
            );
        }
        // Second half of minute: only studio2 reports 100W for 30s
        for s in 30..60 {
            store.record_power_tick(
                m0 + s as f64 + 0.5,
                &[NodePowerSample {
                    node: "studio2".to_string(),
                    watts: 100.0,
                    active: true,
                }],
            );
        }

        // Query 1h window (bucket_s = 60) after minute completes
        let rep = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::H1,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: m0 + 65.0,
            })
            .unwrap();
        let series = rep["series"].as_array().unwrap();
        let bucket = series
            .iter()
            .find(|b| b["ts"].as_i64() == Some(m0 as i64))
            .expect("minute bucket present");
        let avg_w = bucket["avg_watts"].as_f64().unwrap();
        assert!(
            (avg_w - 100.0).abs() < 1.0,
            "staggered 30s@100W + 30s@100W must average ~100W (not 200W), got {avg_w}"
        );
        store.shutdown();
    }

    #[test]
    fn unnamed_member_unknown_cache_backfill_active_wh_and_boundary_proration() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("req.jsonl");
        let db_path = dir.path().join("stats.db");

        // Missing file must NOT mark backfill done permanently
        let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
        store.schedule_backfill(&log_path);
        let rep0 = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::Lifetime,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: 1_800_000_400.0,
            })
            .unwrap();
        assert_eq!(rep0["summary"]["requests"], 0);
        store.shutdown();

        // Now create log file with active_wh + swarm with null member + unknown cached_tokens
        std::fs::write(
            &log_path,
            concat!(
                r#"{"id":"m1","ts_start":1800000350.0,"ts_end":1800000352.0,"model":"ds4.1","swarm":"s1","status":200,"error":false,"bytes_in":10,"bytes_out":20,"path":"/v1/chat/completions","key":"k1","prompt_tokens":1000,"cached_tokens":null,"completion_tokens":50,"active_wh":0.25}"#,
                "\n"
            ),
        )
        .unwrap();
        let store2 = StatsStore::open(Some(&db_path), 0.15).unwrap();
        store2.schedule_backfill(&log_path);

        // Record 60s of 360W (6.0 Wh) in minute 1800000000 (12:00:00..12:01:00)
        // Querying 5m at 1800000359 (since = 1800000059 -> 1s left in minute 1800000000) must prorate to ~1/60th!
        for sec in 0..60 {
            store2.record_power_tick(
                1_800_000_000.0 + sec as f64 + 0.5,
                &[NodePowerSample {
                    node: "studio1".to_string(),
                    watts: 360.0,
                    active: true,
                }],
            );
        }

        let rep = store2
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::M5,
                model: None,
                model_missing: false,
                swarm: Some("s1".to_string()),
                member: None,
                member_missing: true,
                session: None,
                now: 1_800_000_359.0,
            })
            .unwrap();
        assert_eq!(rep["summary"]["requests"], 1, "unnamed member filter must match NULL member");
        assert_eq!(rep["by_swarm"][0]["members"][0]["member"], Value::Null);
        assert_eq!(rep["summary"]["uncached_tokens"], 0, "NULL cached_tokens must NOT be counted as uncached");
        assert_eq!(rep["summary"]["unknown_cache_tokens"], 1000);
        assert!((rep["summary"]["attributed_active_wh"].as_f64().unwrap() - 0.25).abs() < 1e-6);
        let boundary_wh = rep["summary"]["cluster_total_wh"].as_f64().unwrap();
        assert!(
            boundary_wh < 0.25,
            "prorated 1s of 6.0 Wh boundary minute should be ~0.10 Wh, got {boundary_wh}"
        );
        store2.shutdown();
    }

    #[test]
    fn request_crossing_power_tick_classifies_only_active_fraction_as_active() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let t0 = 1_800_000_000.0;
        // Seed initial idle tick at t0 (1.0s idle @ 360W = 0.10 Wh idle)
        store.record_power_tick(
            t0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0,
                active: false,
            }],
        );
        // Request starts at t0 + 0.9 and is STILL running when tick arrives at t0 + 1.0
        store.begin_request("crossing", vec!["studio1".to_string()], t0 + 0.9);
        store.record_power_tick(
            t0 + 1.0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0,
                active: true,
            }],
        );
        let rep = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::M5,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: t0 + 5.0,
            })
            .unwrap();
        let act = rep["summary"]["cluster_active_wh"].as_f64().unwrap();
        let idle = rep["summary"]["cluster_idle_wh"].as_f64().unwrap();
        assert!(
            (act - 0.01).abs() < 1e-6,
            "0.1s crossing request must classify 0.01 Wh as active, got {act}"
        );
        assert!(
            (idle - 0.19).abs() < 1e-6,
            "remaining 1.9s (1.0s initial + 0.9s before start) must be 0.19 Wh idle, got {idle}"
        );
        store.shutdown();
    }

    #[test]
    fn overlapping_partial_node_coverage_reports_true_combined_cluster_watts() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let m0 = 1_800_000_000.0;
        // Two nodes both report 100W for the SAME 30 seconds -> combined cluster draw is 200W
        for s in 0..30 {
            store.record_power_tick(
                m0 + s as f64 + 0.5,
                &[
                    NodePowerSample {
                        node: "studio1".to_string(),
                        watts: 100.0,
                        active: true,
                    },
                    NodePowerSample {
                        node: "studio2".to_string(),
                        watts: 100.0,
                        active: true,
                    },
                ],
            );
        }
        let rep = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::H1,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: m0 + 65.0,
            })
            .unwrap();
        let bucket = rep["series"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["ts"].as_i64() == Some(m0 as i64))
            .expect("minute bucket present");
        let avg_w = bucket["avg_watts"].as_f64().unwrap();
        assert!(
            (avg_w - 200.0).abs() < 1.0,
            "overlapping 30s@100W + 30s@100W must average ~200W (not 100W), got {avg_w}"
        );
        store.shutdown();
    }

    #[test]
    fn legacy_anthropic_backfill_flags_incomplete_and_preserves_live_rows() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("legacy.jsonl");
        let db_path = dir.path().join("stats.db");

        // Pre-populate DB with:
        // 1) A valid LIVE /v1/messages row ("anth-live", from_backfill=0) with exact prompt_tokens=1000
        //    whose JSONL line omitted stats_prompt_tokens & cache_creation_tokens.
        // 2) A stale v1-backfilled /v1/messages row ("anth-old", from_backfill=1) with wrong prompt_tokens=1000.
        {
            let conn = open_and_init_db(Some(&db_path)).unwrap();
            conn.execute(
                "INSERT INTO requests (id, ts_start, ts_end, method, path, model, status, is_error, prompt_tokens, cached_tokens, completion_tokens, bytes_in, bytes_out, active_wh, prompt_tokens_incomplete, from_backfill)
                 VALUES ('anth-live', 1794593800.0, 1794593802.0, 'POST', '/v1/messages', 'claude-x', 200, 0, 1000, 0, 20, 100, 200, 0.08, 0, 0)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO requests (id, ts_start, ts_end, method, path, model, status, is_error, prompt_tokens, cached_tokens, completion_tokens, bytes_in, bytes_out, active_wh, prompt_tokens_incomplete, from_backfill)
                 VALUES ('anth-old', 1794593900.0, 1794593902.0, 'POST', '/v1/messages', 'claude-x', 200, 0, 1000, 500, 30, 100, 200, 0.12, 0, 1)",
                [],
            )
            .unwrap();
        }

        // JSONL contains both rows without cache_creation_tokens or stats_prompt_tokens
        std::fs::write(
            &log_path,
            concat!(
                r#"{"id":"anth-live","ts_start":1794593800.0,"ts_end":1794593802.0,"model":"claude-x","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/messages","key":"k1","prompt_tokens":1000,"cached_tokens":0,"completion_tokens":20}"#,
                "\n",
                r#"{"id":"anth-old","ts_start":1794593900.0,"ts_end":1794593902.0,"model":"claude-x","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/messages","key":"k2","prompt_tokens":1000,"cached_tokens":500,"completion_tokens":30}"#,
                "\n"
            ),
        )
        .unwrap();

        let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
        store.schedule_backfill(&log_path);
        let rep = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::Lifetime,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: 1_795_000_000.0,
            })
            .unwrap();
        assert_eq!(rep["summary"]["requests"], 2);
        // anth-live stays exact (1000, complete); anth-old upgrades to 1500 lower bound (incomplete)
        assert_eq!(rep["summary"]["prompt_tokens"], 2500);
        assert_eq!(rep["summary"]["incomplete_prompt_requests"], 1);
        assert_eq!(rep["summary"]["prompt_tokens_complete"], false);
        // cache_hit_rate uses ONLY complete rows (anth-live: 0/1000 = 0.0), excluding anth-old!
        assert!((rep["summary"]["cache_hit_rate"].as_f64().unwrap() - 0.0).abs() < 1e-6);
        assert!(
            (rep["summary"]["attributed_active_wh"].as_f64().unwrap() - 0.20).abs() < 1e-6,
            "re-backfill must preserve existing active_wh on both rows"
        );
        store.shutdown();
    }

    #[test]
    fn spool_replay_is_idempotent_when_replay_file_survives_after_commit() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("stats.db");
        let now = 1_800_000_000.0;
        let m0 = (now as i64).div_euclid(60) * 60;

        // Pre-initialize DB
        {
            let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
            store.shutdown();
        }

        // Write a .replaying spool file containing a 100 Wh power delta
        let replaying = replaying_path_for(&spool_path_for(&db_path));
        let rec = SpoolRecord::Power(PowerMinuteDelta {
            minute_ts: m0,
            node: "studio1".to_string(),
            watts_ws: 360_000.0,
            measured_s: 60.0,
            active_wh: 100.0,
            idle_wh: 0.0,
            total_wh: 100.0,
        });
        let payload = format!("{}\n", serde_json::to_string(&rec).unwrap());
        std::fs::write(&replaying, &payload).unwrap();

        // First open applies the spool and removes .replaying
        let store1 = StatsStore::open(Some(&db_path), 0.15).unwrap();
        let rep1 = store1
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::M5,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: m0 as f64 + 65.0,
            })
            .unwrap();
        assert!((rep1["summary"]["cluster_total_wh"].as_f64().unwrap() - 100.0).abs() < 1e-6);
        store1.shutdown();

        // Simulate crash/unlink failure: put the exact same .replaying file back on disk
        std::fs::write(&replaying, &payload).unwrap();
        let store2 = StatsStore::open(Some(&db_path), 0.15).unwrap();
        let rep2 = store2
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::M5,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: m0 as f64 + 65.0,
            })
            .unwrap();
        assert!(
            (rep2["summary"]["cluster_total_wh"].as_f64().unwrap() - 100.0).abs() < 1e-6,
            "replaying an already-committed spool file must NOT double-count power"
        );
        assert!(!replaying.exists(), "already-applied replay file must be cleaned up");
        store2.shutdown();
    }

    #[test]
    fn historical_partial_multinode_power_without_coverage_returns_null_avg_watts() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("stats.db");
        let m0 = 1_800_000_000i64;
        {
            let conn = open_and_init_db(Some(&db_path)).unwrap();
            // Insert two partial-minute node rows WITHOUT a power_minute_coverage row
            conn.execute(
                "INSERT INTO power_minutes (minute_ts, node, watts_sum, measured_s, active_wh, idle_wh, total_wh)
                 VALUES (?1, 'studio1', 3000.0, 30.0, 0.833333, 0.0, 0.833333),
                        (?1, 'studio2', 3000.0, 30.0, 0.833333, 0.0, 0.833333)",
                params![m0],
            )
            .unwrap();
        }
        let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
        let rep = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::H1,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: m0 as f64 + 65.0,
            })
            .unwrap();
        let bucket = rep["series"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["ts"].as_i64() == Some(m0))
            .expect("minute bucket present");
        assert_eq!(
            bucket["avg_watts"],
            Value::Null,
            "ambiguous legacy partial multi-node minute must report null avg_watts, not 200W"
        );
        assert!(bucket["cluster_active_wh"].as_f64().unwrap() > 1.6);
        store.shutdown();
    }

    #[test]
    fn shutdown_lock_spills_pending_records_and_replays_on_reopen() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("stats.db");
        let now = 1_800_000_000.0;

        let store1 = StatsStore::open(Some(&db_path), 0.15).unwrap();
        // Hold an EXCLUSIVE lock on the SQLite DB so store1's flush + shutdown cannot write to DB
        let locker = Connection::open(&db_path).unwrap();
        locker.execute_batch("BEGIN EXCLUSIVE;").unwrap();

        store1.record_power_tick(
            now - 2.0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0,
                active: true,
            }],
        );
        store1.record_request(sample_row(
            "spilled-1",
            now - 1.0,
            Some("ds4.1"),
            Some("room-spill"),
            Some("w1"),
            Some("sess-spill"),
            5_000,
            Some(4_000),
            100,
            Some(0.05),
        ));

        // Shut down while DB is locked: worker retries, fails, and spills to stats.db.spool.jsonl
        store1.shutdown();
        assert!(
            spool_path_for(&db_path).exists(),
            "spool file must be written when shutdown flush fails"
        );

        // Release DB lock and open a new StatsStore -> must replay spool automatically
        locker.execute_batch("ROLLBACK;").unwrap();
        drop(locker);

        let store2 = StatsStore::open(Some(&db_path), 0.15).unwrap();
        let rep = store2
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::M5,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now,
            })
            .unwrap();
        assert_eq!(rep["summary"]["requests"], 1, "spilled request must be recovered on reopen");
        assert_eq!(rep["summary"]["prompt_tokens"], 5_000);
        assert!(
            rep["summary"]["cluster_total_wh"].as_f64().unwrap() > 0.0,
            "spilled power bucket must be recovered on reopen"
        );
        assert!(
            !spool_path_for(&db_path).exists(),
            "spool file must be removed after successful replay"
        );
        store2.shutdown();
    }
}
