//! Persistent SQLite stats store for trailing 5m..365d/lifetime token, cache, latency,
//! model, swarm/session, and electricity (Wh/kWh) analytics.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsString;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension, ToSql};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::types::unix_now_s;
use crate::util::emit_structured_log;

const POWER_MAX_TICK_DT_S: f64 = 5.0;
const POWER_LAST_WATTS_FRESH_S: f64 = 15.0;
const POWER_10S_RETENTION_S: i64 = 1800;
const DB_CHANNEL_CAP: usize = 2048;
const MAX_TX_BATCH_MSGS: usize = 64;
const MAX_BACKFILL_LINE_BYTES: usize = 256 * 1024;
const MAX_SWARM_MEMBERS_PER_ROW: i64 = 50;
const MAX_SWARM_MODELS_PER_ROW: i64 = 50;

/// Shared SQL expression for `(cached_tokens, uncached_tokens, unknown_cache_tokens)` across
/// summary, time-series, and every breakdown query so incomplete rows never drift out of sync.
const TOKEN_BUCKETS_SQL: &str = "
    COALESCE(SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MIN(cached_tokens, prompt_tokens) ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MAX(prompt_tokens - cached_tokens, 0) ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN prompt_tokens IS NOT NULL AND (cached_tokens IS NULL OR prompt_tokens_incomplete != 0) THEN prompt_tokens ELSE 0 END), 0)";

/// Shared SQL expression for total prompt tokens with complete, known cache split (hit-rate denominator).
const KNOWN_CACHE_PROMPT_SQL: &str =
    "COALESCE(SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN prompt_tokens ELSE 0 END), 0)";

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

/// Provenance of a row stored in `requests`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowProvenance {
    Live,
    Backfill,
}

impl RowProvenance {
    fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Backfill => "backfill",
        }
    }
}

/// One finished request row persisted in SQLite.
#[derive(Debug, Clone)]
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
    pub prompt_tokens_incomplete: bool,
    pub provenance: RowProvenance,
}

/// One live per-node power reading fed at ~1 Hz from `DisplayService`.
#[derive(Debug, Clone)]
pub struct NodePowerSample {
    pub node: String,
    pub watts: f64,
    pub active: bool,
}

#[derive(Debug, Clone)]
struct PowerMinuteDelta {
    minute_ts: i64,
    node: String,
    watts_ws: f64,
    measured_s: f64,
    active_wh: f64,
    idle_wh: f64,
    total_wh: f64,
}

#[derive(Debug, Clone)]
struct CoverageMinuteDelta {
    minute_ts: i64,
    measured_s: f64,
}

#[derive(Debug, Clone)]
struct Power10sDelta {
    bucket_ts: i64,
    watts_ws: f64,
    measured_s: f64,
    active_wh: f64,
    idle_wh: f64,
}

#[derive(Debug, Clone)]
struct InflightEnergy {
    nodes: Vec<String>,
    wh: f64,
    has_power: bool,
}

#[derive(Debug, Default)]
struct LivePowerState {
    last_cluster_tick_ts: Option<f64>,
    last_attr_ts: HashMap<String, f64>,
    last_watts: HashMap<String, (f64, f64)>,
    /// Disjoint monotonic routed-activity intervals `(start_ts, end_ts)` per node.
    /// Exact interval intersection prevents stale activity from unsampled gaps from
    /// leaking into returning ticks or across minute/10s boundaries.
    active_intervals: HashMap<String, Vec<(f64, f64)>>,
    inflight: HashMap<String, InflightEnergy>,
}

enum DbMsg {
    InsertRequest(Box<RequestStatsRow>),
    UpsertPower(Vec<PowerMinuteDelta>, Vec<CoverageMinuteDelta>, Vec<Power10sDelta>),
    BackfillJsonl(PathBuf),
    Query(Box<PendingQuery>),
}

struct PendingQuery {
    query: HistoryQuery,
    electricity_usd_per_kwh: f64,
    reply: mpsc::SyncSender<Result<Value, String>>,
}

#[derive(Debug, Default)]
struct GapTelemetry {
    write_errors: AtomicU64,
    unpersisted_gap_requests: AtomicU64,
    unpersisted_gap_power_deltas: AtomicU64,
    unpersisted_backfill_incomplete: AtomicBool,
    last_gap_ts: AtomicU64,
    last_write_error: Mutex<Option<String>>,
}

impl GapTelemetry {
    fn set_last_error(&self, err: &str) {
        let mut guard = self
            .last_write_error
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Some(err.chars().take(240).collect());
    }

    fn record_write_error(&self, err: &str) {
        self.write_errors.fetch_add(1, Ordering::Relaxed);
        self.set_last_error(err);
    }

    fn record_backfill_incomplete(&self, err: &str) {
        self.unpersisted_backfill_incomplete
            .store(true, Ordering::Release);
        let ts = unix_now_s().max(0.0) as u64;
        self.last_gap_ts.fetch_max(ts, Ordering::AcqRel);
        self.record_write_error(err);
    }

    fn record_dropped_requests(&self, count: u64, err: &str) {
        if count > 0 {
            self.unpersisted_gap_requests
                .fetch_add(count, Ordering::AcqRel);
            let ts = unix_now_s().max(0.0) as u64;
            self.last_gap_ts.fetch_max(ts, Ordering::AcqRel);
        }
        self.record_write_error(err);
    }

    fn record_dropped_power(&self, count: u64, err: &str) {
        if count > 0 {
            self.unpersisted_gap_power_deltas
                .fetch_add(count, Ordering::AcqRel);
            let ts = unix_now_s().max(0.0) as u64;
            self.last_gap_ts.fetch_max(ts, Ordering::AcqRel);
        }
        self.record_write_error(err);
    }

    fn snapshot_unpersisted(&self) -> (u64, u64, bool, u64) {
        let reqs = self.unpersisted_gap_requests.load(Ordering::Acquire);
        let pwr = self.unpersisted_gap_power_deltas.load(Ordering::Acquire);
        let bf_inc = self.unpersisted_backfill_incomplete.load(Ordering::Acquire);
        let ts = self.last_gap_ts.load(Ordering::Acquire);
        (reqs, pwr, bf_inc, ts)
    }

    fn mark_persisted(&self, reqs: u64, pwr: u64, bf_inc: bool) {
        if reqs > 0 {
            self.unpersisted_gap_requests
                .fetch_sub(reqs, Ordering::AcqRel);
        }
        if pwr > 0 {
            self.unpersisted_gap_power_deltas
                .fetch_sub(pwr, Ordering::AcqRel);
        }
        if bf_inc {
            self.unpersisted_backfill_incomplete
                .store(false, Ordering::Release);
        }
    }

    fn last_error(&self) -> Option<String> {
        self.last_write_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// Thread-safe, bounded-memory SQLite WAL stats store backed by a dedicated writer/reader actor.
pub struct StatsStore {
    tx: Mutex<Option<SyncSender<DbMsg>>>,
    live: Mutex<LivePowerState>,
    worker: Mutex<Option<JoinHandle<Result<(), String>>>>,
    electricity_usd_per_kwh: f64,
    telemetry: Arc<GapTelemetry>,
    shutting_down: Arc<AtomicBool>,
    db_path: Option<PathBuf>,
}

impl std::fmt::Debug for StatsStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatsStore")
            .field("db_path", &self.db_path)
            .field("electricity_usd_per_kwh", &self.electricity_usd_per_kwh)
            .field(
                "write_errors",
                &self.telemetry.write_errors.load(Ordering::Relaxed),
            )
            .field(
                "unpersisted_gap_requests",
                &self
                    .telemetry
                    .unpersisted_gap_requests
                    .load(Ordering::Relaxed),
            )
            .field(
                "unpersisted_gap_power_deltas",
                &self
                    .telemetry
                    .unpersisted_gap_power_deltas
                    .load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl StatsStore {
    /// Open (or create) a SQLite stats database at `path` (or `:memory:` when `None`).
    pub fn open(path: Option<&Path>, electricity_usd_per_kwh: f64) -> Result<Arc<Self>, String> {
        let conn = open_and_init_db(path)?;
        let db_path = path.map(PathBuf::from);
        let telemetry = Arc::new(GapTelemetry::default());
        let shutting_down = Arc::new(AtomicBool::new(false));
        let tel_c = Arc::clone(&telemetry);
        let sd_c = Arc::clone(&shutting_down);
        let (tx, rx) = mpsc::sync_channel::<DbMsg>(DB_CHANNEL_CAP);
        let handle = thread::Builder::new()
            .name("mlx-router-stats-db".to_string())
            .spawn(move || run_db_actor(conn, rx, tel_c, sd_c))
            .map_err(|e| format!("failed spawning stats db thread: {e}"))?;

        Ok(Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            live: Mutex::new(LivePowerState::default()),
            worker: Mutex::new(Some(handle)),
            electricity_usd_per_kwh,
            telemetry,
            shutting_down,
            db_path,
        }))
    }

    fn send_msg(&self, msg: DbMsg) -> Result<(), TrySendError<DbMsg>> {
        // Clone the SyncSender and release self.tx BEFORE send/try_send so a blocked
        // :memory: producer can never hold self.tx and stall shutdown_checked().
        let tx_opt = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        match tx_opt {
            Some(tx) => {
                if self.db_path.is_none() {
                    tx.send(msg).map_err(|e| TrySendError::Disconnected(e.0))
                } else {
                    tx.try_send(msg)
                }
            }
            None => Err(TrySendError::Disconnected(msg)),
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
    /// Snapshot `(unpersisted_gap_requests, unpersisted_gap_power_deltas, write_errors)` for shutdown logging.
    pub fn gap_snapshot(&self) -> (u64, u64, u64) {
        let (r, p, _, _) = self.telemetry.snapshot_unpersisted();
        (r, p, self.telemetry.write_errors.load(Ordering::Relaxed))
    }

    /// Attach or update the serving nodes for an active request after connect/handshake succeeds.
    pub fn attach_request_nodes(&self, rid: &str, nodes: Vec<String>, now: f64) {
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

    /// Detach a rejected or retried upstream attempt: first settle shared nodes up to `now`
    /// so concurrent peers receive their exact split for the shared sub-interval, then clear
    /// `rid`'s own provisional energy so a subsequent retry starts with a clean slate.
    pub fn discard_request_attempt(&self, rid: &str, now: f64) {
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        let nodes = live
            .inflight
            .get(rid)
            .map(|e| e.nodes.clone())
            .unwrap_or_default();
        if now.is_finite() {
            for node in &nodes {
                settle_node_attribution(&mut live, node, now, None);
            }
        }
        if let Some(entry) = live.inflight.get_mut(rid) {
            entry.nodes.clear();
            entry.wh = 0.0;
            entry.has_power = false;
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
    /// Each tick is flushed immediately to the bounded SQLite WAL actor (zero 15s volatile buffer).
    pub fn record_power_tick(&self, now: f64, samples: &[NodePowerSample]) {
        if samples.is_empty() || !now.is_finite() {
            return;
        }
        let (to_flush, cov_flush, b10_flush): (
            Vec<PowerMinuteDelta>,
            Vec<CoverageMinuteDelta>,
            Vec<Power10sDelta>,
        ) = {
            let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
            let valid_samples: Vec<&NodePowerSample> = samples
                .iter()
                .filter(|s| s.watts.is_finite() && s.watts >= 0.0)
                .collect();
            if valid_samples.is_empty() {
                return;
            }

            // Compute a single monotonic cluster tick interval first so out-of-order ticks never
            // overwrite last_watts and returning nodes never bill across unsampled gaps.
            let cluster_dt = match live.last_cluster_tick_ts {
                Some(prev) if now > prev => {
                    live.last_cluster_tick_ts = Some(now);
                    (now - prev).clamp(0.0, POWER_MAX_TICK_DT_S)
                }
                Some(_) => return,
                None => {
                    live.last_cluster_tick_ts = Some(now);
                    1.0
                }
            };
            if cluster_dt <= 0.0 {
                return;
            }

            let mut tick_power: HashMap<(i64, String), PowerMinuteDelta> = HashMap::new();
            let mut tick_coverage: HashMap<i64, f64> = HashMap::new();
            let mut tick_10s: HashMap<i64, Power10sDelta> = HashMap::new();

            // Record cluster-level wall-clock coverage across minute and 10-second boundaries.
            {
                let mut seg_start = now - cluster_dt;
                while seg_start < now - 1e-9 {
                    let m_ts = (seg_start.floor() as i64).div_euclid(60) * 60;
                    let seg_end = now.min((m_ts + 60) as f64);
                    let seg_dt = (seg_end - seg_start).max(0.0);
                    if seg_dt <= 0.0 {
                        break;
                    }
                    let slot = tick_coverage.entry(m_ts).or_insert(0.0);
                    *slot = (*slot + seg_dt).min(60.0);
                    seg_start = seg_end;
                }
                let mut seg_start = now - cluster_dt;
                while seg_start < now - 1e-9 {
                    let b_ts = (seg_start.floor() as i64).div_euclid(10) * 10;
                    let seg_end = now.min((b_ts + 10) as f64);
                    let seg_dt = (seg_end - seg_start).max(0.0);
                    if seg_dt <= 0.0 {
                        break;
                    }
                    let entry = tick_10s.entry(b_ts).or_insert(Power10sDelta {
                        bucket_ts: b_ts,
                        watts_ws: 0.0,
                        measured_s: 0.0,
                        active_wh: 0.0,
                        idle_wh: 0.0,
                    });
                    entry.measured_s = (entry.measured_s + seg_dt).min(10.0);
                    seg_start = seg_end;
                }
            }

            for sample in valid_samples {
                // Settle active request attribution up to `now` using this tick's watts.
                settle_node_attribution(&mut live, &sample.node, now, Some(sample.watts));
                // Update last_watts only monotonically (never replace newer reading with older).
                let should_update_watts = live
                    .last_watts
                    .get(&sample.node)
                    .map(|(ts, _)| now >= *ts)
                    .unwrap_or(true);
                if should_update_watts {
                    live.last_watts
                        .insert(sample.node.clone(), (now, sample.watts));
                }

                let dt = cluster_dt;
                let tick_start = now - dt;
                let intervals = live
                    .active_intervals
                    .get(&sample.node)
                    .cloned()
                    .unwrap_or_default();
                let node_had_routed_activity =
                    interval_overlap_s(&intervals, tick_start, now) > 0.0;

                let mut seg_start = tick_start;
                while seg_start < now - 1e-9 {
                    let m_ts = (seg_start.floor() as i64).div_euclid(60) * 60;
                    let seg_end = now.min((m_ts + 60) as f64);
                    let seg_dt = (seg_end - seg_start).max(0.0);
                    if seg_dt <= 0.0 {
                        break;
                    }
                    let routed_s = interval_overlap_s(&intervals, seg_start, seg_end).min(seg_dt);
                    let seg_active_s = if node_had_routed_activity {
                        routed_s
                    } else if sample.active {
                        seg_dt
                    } else {
                        0.0
                    };
                    let total_wh = sample.watts * seg_dt / 3600.0;
                    let active_wh = sample.watts * seg_active_s / 3600.0;
                    let idle_wh = (total_wh - active_wh).max(0.0);
                    let entry = tick_power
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

                // Populate exact 10-second buckets for 5m / 15m charts without expanding minutes.
                let mut seg_start = tick_start;
                while seg_start < now - 1e-9 {
                    let b_ts = (seg_start.floor() as i64).div_euclid(10) * 10;
                    let seg_end = now.min((b_ts + 10) as f64);
                    let seg_dt = (seg_end - seg_start).max(0.0);
                    if seg_dt <= 0.0 {
                        break;
                    }
                    let routed_10s = interval_overlap_s(&intervals, seg_start, seg_end).min(seg_dt);
                    let seg_active_s = if node_had_routed_activity {
                        routed_10s
                    } else if sample.active {
                        seg_dt
                    } else {
                        0.0
                    };
                    let total_wh = sample.watts * seg_dt / 3600.0;
                    let active_wh = sample.watts * seg_active_s / 3600.0;
                    let idle_wh = (total_wh - active_wh).max(0.0);
                    if let Some(entry) = tick_10s.get_mut(&b_ts) {
                        entry.watts_ws += sample.watts * seg_dt;
                        entry.active_wh += active_wh;
                        entry.idle_wh += idle_wh;
                    }
                    seg_start = seg_end;
                }

                // Prune intervals consumed by this tick for sample.node.
                if let Some(list) = live.active_intervals.get_mut(&sample.node) {
                    list.retain(|&(_, end)| end > now);
                }
            }

            // Prune stale intervals on absent nodes older than the current tick window so
            // returning nodes never charge earlier unsampled activity into a later interval.
            let prune_before = now - cluster_dt;
            live.active_intervals.retain(|_, list| {
                list.retain(|&(_, end)| end > prune_before);
                !list.is_empty()
            });

            let pm: Vec<PowerMinuteDelta> = tick_power.into_values().collect();
            let cov: Vec<CoverageMinuteDelta> = tick_coverage
                .into_iter()
                .map(|(minute_ts, measured_s)| CoverageMinuteDelta {
                    minute_ts,
                    measured_s,
                })
                .collect();
            let b10: Vec<Power10sDelta> = tick_10s.into_values().collect();
            (pm, cov, b10)
        };

        if !to_flush.is_empty() || !cov_flush.is_empty() || !b10_flush.is_empty() {
            let delta_count = to_flush.len() as u64;
            if let Err(err) = self.send_msg(DbMsg::UpsertPower(to_flush, cov_flush, b10_flush)) {
                let reason = match err {
                    TrySendError::Full(_) => "stats db queue full",
                    TrySendError::Disconnected(_) => "stats db worker closed",
                };
                // Never perform blocking stderr I/O on the caller hot path; record atomically.
                self.telemetry.record_dropped_power(delta_count, reason);
            }
        }
    }

    /// Enqueue a finished request row without blocking the proxy hot path.
    pub fn record_request(&self, row: RequestStatsRow) {
        if let Err(err) = self.send_msg(DbMsg::InsertRequest(Box::new(row))) {
            let reason = match err {
                TrySendError::Full(_) => "stats db queue full",
                TrySendError::Disconnected(_) => "stats db worker closed",
            };
            // Never perform blocking stderr I/O on the Tokio proxy hot path; record atomically.
            self.telemetry.record_dropped_requests(1, reason);
        }
    }

    /// Query historical stats synchronously (intended to be called inside `spawn_blocking`).
    pub fn query_history_blocking(&self, query: HistoryQuery) -> Result<Value, String> {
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

    /// Signal bounded shutdown, close the channel, and join the DB worker,
    /// returning an error if SQLite could not commit remaining queued writes or gap metadata.
    pub fn shutdown_checked(&self) -> Result<(), String> {
        self.shutting_down.store(true, Ordering::Release);
        // Closing the sender signals EOF after queued writes drain, so join can never deadlock.
        let _ = self.tx.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(handle) = self.worker.lock().unwrap_or_else(|e| e.into_inner()).take() {
            match handle.join() {
                Ok(res) => return res,
                Err(_) => return Err("stats db worker thread panicked".to_string()),
            }
        }
        Ok(())
    }

    /// Close the channel and join the DB worker cleanly, logging any terminal flush failure.
    pub fn shutdown(&self) {
        if let Err(err) = self.shutdown_checked() {
            emit_structured_log(&json!({
                "event": "stats_db_shutdown_error",
                "error": err,
                "unpersisted_gap_requests": self.telemetry.unpersisted_gap_requests.load(Ordering::Acquire),
                "unpersisted_gap_power_deltas": self.telemetry.unpersisted_gap_power_deltas.load(Ordering::Acquire),
            }));
        }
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
    // Advance last_attr_ts strictly monotonically so an earlier ts_end passed to
    // finish_request_energy after a 1 Hz power tick never moves settlement backwards.
    let prev_ts = match live.last_attr_ts.get(node).copied() {
        Some(prev) if now > prev => {
            live.last_attr_ts.insert(node.to_string(), now);
            prev
        }
        Some(_) => return,
        None => {
            live.last_attr_ts.insert(node.to_string(), now);
            return;
        }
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
    // Record the exact monotonic routed-activity interval `(now - dt, now)` for exact
    // tick/minute/10s intersection (keeping at most recent intervals within POWER_MAX_TICK_DT_S).
    let list = live.active_intervals.entry(node.to_string()).or_default();
    let keep_after = now - POWER_MAX_TICK_DT_S - 1.0;
    list.retain(|&(_, end)| end > keep_after);
    list.push((now - dt, now));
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

fn interval_overlap_s(intervals: &[(f64, f64)], start: f64, end: f64) -> f64 {
    if end <= start || intervals.is_empty() {
        return 0.0;
    }
    let mut total = 0.0;
    for &(a, b) in intervals {
        let ov = b.min(end) - a.max(start);
        if ov > 0.0 {
            total += ov;
        }
    }
    total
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
    let mut conn = match path {
        Some(p) => {
            if let Some(parent) = p.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)
                        .map_err(|e| format!("failed creating stats db dir: {e}"))?;
                }
            }
            ensure_private_file_0600(p)?;
            Connection::open(p)
                .map_err(|e| format!("failed opening stats db {}: {e}", p.display()))?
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
             provenance TEXT NOT NULL DEFAULT 'unknown'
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
         CREATE TABLE IF NOT EXISTS power_10s (
             bucket_ts INTEGER PRIMARY KEY,
             watts_sum REAL NOT NULL,
             measured_s REAL NOT NULL,
             active_wh REAL NOT NULL,
             idle_wh REAL NOT NULL
         );",
    )
    .map_err(|e| format!("failed initializing stats db schema: {e}"))?;

    if let Some(p) = path {
        // Tighten WAL / SHM sidecar files if SQLite created them.
        for suffix in ["-wal", "-shm"] {
            let mut os = OsString::from(p.as_os_str());
            os.push(suffix);
            let sidecar = PathBuf::from(os);
            if sidecar.exists() {
                ensure_private_file_0600(&sidecar)?;
            }
        }
    }

    migrate_requests_schema(&mut conn)?;

    if let Some(p) = path {
        recover_legacy_spool_if_present(&mut conn, p)?;
    }

    Ok(conn)
}

#[cfg(unix)]
fn ensure_private_file_0600(path: &Path) -> Result<(), String> {
    use std::fs::OpenOptions;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .map_err(|e| format!("failed opening stats file {}: {e}", path.display()))?;
    let meta = file
        .metadata()
        .map_err(|e| format!("failed stating stats file {}: {e}", path.display()))?;
    let mode = meta.permissions().mode();
    if mode & 0o077 != 0 {
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(|e| {
                format!(
                    "refusing permissive stats file {} (mode {:o}): {e}",
                    path.display(),
                    mode & 0o777
                )
            })?;
        let verify_mode = file
            .metadata()
            .map_err(|e| format!("failed re-stating stats file {}: {e}", path.display()))?
            .permissions()
            .mode();
        if verify_mode & 0o077 != 0 {
            return Err(format!(
                "stats file {} remains group/world accessible (mode {:o})",
                path.display(),
                verify_mode & 0o777
            ));
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn ensure_private_file_0600(_path: &Path) -> Result<(), String> {
    Ok(())
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum LegacySpoolRecord {
    Request(Box<LegacySpoolRequest>),
    Power(LegacySpoolPower),
    Coverage(LegacySpoolCoverage),
}

#[derive(Deserialize)]
struct LegacySpoolRequest {
    id: String,
    ts_start: f64,
    ts_end: f64,
    method: String,
    path: String,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    swarm: Option<String>,
    #[serde(default)]
    member: Option<String>,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    sticky_key: Option<String>,
    #[serde(default)]
    ua: Option<String>,
    #[serde(default)]
    group_name: Option<String>,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    status: Option<i64>,
    #[serde(default)]
    is_error: bool,
    #[serde(default)]
    prompt_tokens: Option<u64>,
    #[serde(default)]
    cached_tokens: Option<u64>,
    #[serde(default)]
    completion_tokens: Option<u64>,
    #[serde(default)]
    ttfb_ms: Option<f64>,
    #[serde(default)]
    ttft_ms: Option<f64>,
    #[serde(default)]
    dur_ms: Option<f64>,
    #[serde(default)]
    total_ms: Option<f64>,
    #[serde(default)]
    bytes_in: u64,
    #[serde(default)]
    bytes_out: u64,
    #[serde(default)]
    active_wh: Option<f64>,
    #[serde(default)]
    prompt_tokens_incomplete: bool,
    #[serde(default)]
    from_backfill: bool,
}

#[derive(Deserialize)]
struct LegacySpoolPower {
    minute_ts: i64,
    node: String,
    watts_ws: f64,
    measured_s: f64,
    active_wh: f64,
    idle_wh: f64,
    total_wh: f64,
}

#[derive(Deserialize)]
struct LegacySpoolCoverage {
    minute_ts: i64,
    measured_s: f64,
}

fn sha256_file_streaming(path: &Path) -> Result<String, String> {
    let mut f = File::open(path).map_err(|e| format!("open {} for hash failed: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = f
            .read(&mut buf)
            .map_err(|e| format!("read {} for hash failed: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn applied_spools_table_exists(conn: &Connection) -> Result<bool, String> {
    let exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'applied_spools'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| format!("check applied_spools table error: {e}"))?;
    Ok(exists.is_some())
}

/// One-time streaming, O(1)-RAM recovery of any legacy `.spool.jsonl` or `.spool.jsonl.replaying`
/// file left behind by an earlier pre-redesign build on this branch. Never creates new spool files.
fn recover_legacy_spool_if_present(conn: &mut Connection, db_path: &Path) -> Result<(), String> {
    let mut spool_os = OsString::from(db_path.as_os_str());
    spool_os.push(".spool.jsonl");
    let spool_path = PathBuf::from(spool_os);
    let mut rep_os = OsString::from(spool_path.as_os_str());
    rep_os.push(".replaying");
    let replaying_path = PathBuf::from(rep_os);

    let has_applied_spools = applied_spools_table_exists(conn)?;

    for src in [replaying_path, spool_path] {
        let meta = match std::fs::metadata(&src) {
            Ok(m) if m.len() > 0 => m,
            Ok(_) => {
                let _ = std::fs::remove_file(&src);
                continue;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("stat legacy spool {}: {e}", src.display())),
        };

        // 1. Streaming SHA-256 check against old `applied_spools` table (prevents double-applying
        //    a `.replaying` file committed by the previous build before unlink).
        let batch_hash = sha256_file_streaming(&src)?;
        if has_applied_spools {
            let already_applied: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM applied_spools WHERE batch_id = ?1",
                    params![batch_hash],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| format!("query applied_spools error: {e}"))?;
            if already_applied.is_some() {
                if let Ok(f) = std::fs::OpenOptions::new().write(true).open(&src) {
                    let _ = f.set_len(0);
                }
                let _ = std::fs::remove_file(&src);
                continue;
            }
        }

        let canon = std::fs::canonicalize(&src).unwrap_or_else(|_| src.clone());
        let sig_key = format!("legacy_spool_recovered:{}", canon.to_string_lossy());
        let file_sig = file_backfill_sig(&meta);
        let already_meta: Option<String> = conn
            .query_row(
                "SELECT value FROM meta WHERE key = ?1",
                params![sig_key],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| format!("legacy spool meta query error: {e}"))?;
        if already_meta.as_deref() == Some(file_sig.as_str()) {
            let _ = std::fs::remove_file(&src);
            continue;
        }

        // 2. Stream line-by-line directly into ONE SQLite transaction (strictly O(1) memory).
        let file = File::open(&src)
            .map_err(|e| format!("open legacy spool {}: {e}", src.display()))?;
        let mut reader = BufReader::new(file);
        let mut line_buf = Vec::new();
        let mut skipped_records: u64 = 0;

        let tx = conn
            .transaction()
            .map_err(|e| format!("legacy spool begin tx error: {e}"))?;
        {
            let mut req_stmt = tx
                .prepare_cached(
                    "INSERT OR REPLACE INTO requests (
                        id, ts_start, ts_end, method, path, model, swarm, member, session_id, sticky_key,
                        ua, group_name, mode, status, is_error, prompt_tokens, cached_tokens,
                        completion_tokens, ttfb_ms, ttft_ms, dur_ms, total_ms, bytes_in, bytes_out,
                        active_wh, prompt_tokens_incomplete, provenance
                    ) VALUES (
                        ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10,
                        ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                        ?18, ?19, ?20, ?21, ?22, ?23, ?24,
                        ?25, ?26, ?27
                    )",
                )
                .map_err(|e| format!("legacy spool req prepare error: {e}"))?;
            let mut pwr_stmt = tx
                .prepare_cached(
                    "INSERT INTO power_minutes (
                        minute_ts, node, watts_sum, measured_s, active_wh, idle_wh, total_wh
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                    ON CONFLICT(minute_ts, node) DO UPDATE SET
                        watts_sum = watts_sum + excluded.watts_sum,
                        measured_s = MIN(60.0, measured_s + excluded.measured_s),
                        active_wh = active_wh + excluded.active_wh,
                        idle_wh = idle_wh + excluded.idle_wh,
                        total_wh = total_wh + excluded.total_wh",
                )
                .map_err(|e| format!("legacy spool pwr prepare error: {e}"))?;
            let mut cov_stmt = tx
                .prepare_cached(
                    "INSERT INTO power_minute_coverage (minute_ts, measured_s)
                     VALUES (?1, ?2)
                     ON CONFLICT(minute_ts) DO UPDATE SET
                         measured_s = MIN(60.0, measured_s + excluded.measured_s)",
                )
                .map_err(|e| format!("legacy spool cov prepare error: {e}"))?;

            loop {
                match read_capped_line(&mut reader, &mut line_buf, MAX_BACKFILL_LINE_BYTES, None)
                    .map_err(|e| format!("read legacy spool {}: {e}", src.display()))?
                {
                    None => break,
                    Some(false) => {
                        skipped_records += 1;
                        continue;
                    }
                    Some(true) => {}
                }
                let Ok(text) = std::str::from_utf8(&line_buf) else {
                    skipped_records += 1;
                    continue;
                };
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    continue;
                }
                match serde_json::from_str::<LegacySpoolRecord>(trimmed) {
                    Ok(LegacySpoolRecord::Request(r)) => {
                        let prov = if r.from_backfill { "backfill" } else { "live" };
                        req_stmt
                            .execute(params![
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
                                prov,
                            ])
                            .map_err(|e| format!("legacy spool req insert error: {e}"))?;
                    }
                    Ok(LegacySpoolRecord::Power(p)) => {
                        pwr_stmt
                            .execute(params![
                                p.minute_ts,
                                p.node,
                                p.watts_ws,
                                p.measured_s.min(60.0),
                                p.active_wh,
                                p.idle_wh,
                                p.total_wh,
                            ])
                            .map_err(|e| format!("legacy spool pwr insert error: {e}"))?;
                    }
                    Ok(LegacySpoolRecord::Coverage(c)) => {
                        cov_stmt
                            .execute(params![c.minute_ts, c.measured_s.min(60.0)])
                            .map_err(|e| format!("legacy spool cov insert error: {e}"))?;
                    }
                    Err(_) => {
                        skipped_records += 1;
                    }
                }
            }
        }
        if skipped_records > 0 {
            write_gap_meta_tx(
                &tx,
                skipped_records,
                0,
                None,
                unix_now_s().max(0.0) as u64,
            )
            .map_err(|e| format!("legacy spool gap meta error: {e}"))?;
        }
        if has_applied_spools {
            tx.execute(
                "INSERT OR IGNORE INTO applied_spools (batch_id, applied_at) VALUES (?1, ?2)",
                params![batch_hash, unix_now_s()],
            )
            .map_err(|e| format!("legacy spool applied_spools insert error: {e}"))?;
        }
        tx.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
            params![sig_key, file_sig],
        )
        .map_err(|e| format!("legacy spool meta update error: {e}"))?;
        tx.commit()
            .map_err(|e| format!("legacy spool commit error: {e}"))?;

        if let Ok(f) = std::fs::OpenOptions::new().write(true).open(&src) {
            let _ = f.set_len(0);
        }
        let _ = std::fs::remove_file(&src);
    }
    Ok(())
}

fn migrate_requests_schema(conn: &mut Connection) -> Result<(), String> {
    let cols: Vec<String> = {
        let mut stmt = conn
            .prepare("PRAGMA table_info(requests)")
            .map_err(|e| format!("table_info prepare error: {e}"))?;
        let mapped = stmt
            .query_map([], |row| row.get::<_, String>(1))
            .map_err(|e| format!("table_info query error: {e}"))?;
        mapped
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("table_info row error: {e}"))?
    };

    let need_incomplete = !cols.iter().any(|c| c == "prompt_tokens_incomplete");
    let need_provenance = !cols.iter().any(|c| c == "provenance");
    let has_from_backfill = cols.iter().any(|c| c == "from_backfill");
    let prov_migrated: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'schema_provenance_migrated'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| format!("meta read schema_provenance_migrated error: {e}"))?;
    let need_from_backfill_copy = has_from_backfill && prov_migrated.as_deref() != Some("1");

    if !need_incomplete && !need_provenance && !need_from_backfill_copy {
        return Ok(());
    }

    // Wrap DDL + backfill migration + completion marker in ONE atomic SQLite transaction
    // so an interrupted migration always resumes cleanly on next startup.
    let tx = conn
        .transaction()
        .map_err(|e| format!("schema migration begin tx error: {e}"))?;
    if need_incomplete {
        tx.execute(
            "ALTER TABLE requests ADD COLUMN prompt_tokens_incomplete INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(|e| format!("migrate requests.prompt_tokens_incomplete error: {e}"))?;
    }
    if need_provenance {
        tx.execute(
            "ALTER TABLE requests ADD COLUMN provenance TEXT NOT NULL DEFAULT 'unknown'",
            [],
        )
        .map_err(|e| format!("migrate requests.provenance error: {e}"))?;
    }
    if need_from_backfill_copy {
        tx.execute(
            "UPDATE requests SET provenance = 'backfill' WHERE from_backfill != 0 AND provenance = 'unknown'",
            [],
        )
        .map_err(|e| format!("migrate requests.from_backfill -> provenance error: {e}"))?;
        tx.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('schema_provenance_migrated', '1')",
            [],
        )
        .map_err(|e| format!("migrate schema_provenance_migrated marker error: {e}"))?;
    }
    tx.commit()
        .map_err(|e| format!("schema migration commit error: {e}"))
}

fn merge_power_10s_delta(pending: &mut HashMap<i64, Power10sDelta>, b: Power10sDelta) {
    let entry = pending.entry(b.bucket_ts).or_insert(Power10sDelta {
        bucket_ts: b.bucket_ts,
        watts_ws: 0.0,
        measured_s: 0.0,
        active_wh: 0.0,
        idle_wh: 0.0,
    });
    entry.watts_ws += b.watts_ws;
    entry.measured_s = (entry.measured_s + b.measured_s).min(10.0);
    entry.active_wh += b.active_wh;
    entry.idle_wh += b.idle_wh;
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

fn read_meta_u64(conn: &Connection, key: &str) -> Result<u64, String> {
    let val: Option<String> = conn
        .query_row("SELECT value FROM meta WHERE key = ?1", params![key], |r| {
            r.get(0)
        })
        .optional()
        .map_err(|e| format!("meta read {key} error: {e}"))?;
    Ok(val.and_then(|s| s.parse::<u64>().ok()).unwrap_or(0))
}

fn write_gap_meta_tx(
    tx: &rusqlite::Transaction<'_>,
    add_reqs: u64,
    add_pwr: u64,
    backfill_incomplete: Option<bool>,
    last_gap_ts: u64,
) -> rusqlite::Result<()> {
    if add_reqs > 0 {
        tx.execute(
            "INSERT INTO meta (key, value) VALUES ('gap_requests', CAST(?1 AS TEXT))
             ON CONFLICT(key) DO UPDATE SET
                 value = CAST(CAST(meta.value AS INTEGER) + ?1 AS TEXT)",
            params![add_reqs as i64],
        )?;
    }
    if add_pwr > 0 {
        tx.execute(
            "INSERT INTO meta (key, value) VALUES ('gap_power_deltas', CAST(?1 AS TEXT))
             ON CONFLICT(key) DO UPDATE SET
                 value = CAST(CAST(meta.value AS INTEGER) + ?1 AS TEXT)",
            params![add_pwr as i64],
        )?;
    }
    if let Some(inc) = backfill_incomplete {
        let val = if inc { "1" } else { "0" };
        tx.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('backfill_incomplete', ?1)",
            params![val],
        )?;
    }
    if (add_reqs > 0 || add_pwr > 0 || backfill_incomplete == Some(true)) && last_gap_ts > 0 {
        tx.execute(
            "INSERT INTO meta (key, value) VALUES ('last_gap_ts', CAST(?1 AS TEXT))
             ON CONFLICT(key) DO UPDATE SET
                 value = CAST(MAX(CAST(meta.value AS INTEGER), ?1) AS TEXT)",
            params![last_gap_ts as i64],
        )?;
    }
    Ok(())
}

fn persist_unpersisted_gaps(
    conn: &mut Connection,
    telemetry: &GapTelemetry,
) -> rusqlite::Result<()> {
    let (snap_r, snap_p, snap_bf, snap_ts) = telemetry.snapshot_unpersisted();
    if snap_r == 0 && snap_p == 0 && !snap_bf {
        return Ok(());
    }
    let tx = conn.transaction()?;
    write_gap_meta_tx(
        &tx,
        snap_r,
        snap_p,
        if snap_bf { Some(true) } else { None },
        snap_ts,
    )?;
    tx.commit()?;
    telemetry.mark_persisted(snap_r, snap_p, snap_bf);
    Ok(())
}

fn run_db_actor(
    mut conn: Connection,
    rx: mpsc::Receiver<DbMsg>,
    telemetry: Arc<GapTelemetry>,
    shutting_down: Arc<AtomicBool>,
) -> Result<(), String> {
    let mut shutdown_busy_lowered = false;
    let mut shutdown_failed_err: Option<String> = None;
    let mut pending_backfill: Vec<PathBuf> = Vec::new();
    let mut logged_gap_reqs: u64 = 0;
    let mut logged_gap_pwr: u64 = 0;

    while let Ok(mut msg) = rx.recv() {
        if shutting_down.load(Ordering::Acquire) && !shutdown_busy_lowered {
            let _ = conn.busy_timeout(Duration::from_millis(100));
            shutdown_busy_lowered = true;
        }

        let mut reqs: Vec<RequestStatsRow> = Vec::new();
        let mut power_map: HashMap<(i64, String), PowerMinuteDelta> = HashMap::new();
        let mut power_delta_count: u64 = 0;
        let mut cov_map: HashMap<i64, f64> = HashMap::new();
        let mut b10_map: HashMap<i64, Power10sDelta> = HashMap::new();
        let mut query_opt: Option<PendingQuery> = None;
        let mut batch_msgs = 0usize;

        loop {
            batch_msgs += 1;
            match msg {
                DbMsg::InsertRequest(r) => reqs.push(*r),
                DbMsg::UpsertPower(deltas, cov_deltas, b10_deltas) => {
                    power_delta_count += deltas.len() as u64;
                    for p in deltas {
                        merge_power_delta(&mut power_map, p);
                    }
                    for c in cov_deltas {
                        merge_coverage_delta(&mut cov_map, c);
                    }
                    for b in b10_deltas {
                        merge_power_10s_delta(&mut b10_map, b);
                    }
                }
                DbMsg::BackfillJsonl(p) => {
                    if !pending_backfill.contains(&p) {
                        pending_backfill.push(p);
                    }
                }
                DbMsg::Query(q) => {
                    query_opt = Some(*q);
                }
            }
            if query_opt.is_some() || batch_msgs >= MAX_TX_BATCH_MSGS {
                break;
            }
            match rx.try_recv() {
                Ok(next) => msg = next,
                Err(_) => break,
            }
        }

        // Emit structured drop telemetry from the actor thread (never blocking Tokio proxy tasks).
        let (cur_unp_r, cur_unp_p, _, _) = telemetry.snapshot_unpersisted();
        if cur_unp_r > logged_gap_reqs || cur_unp_p > logged_gap_pwr {
            emit_structured_log(&json!({
                "event": "stats_db_queue_drops_observed",
                "unpersisted_gap_requests": cur_unp_r,
                "unpersisted_gap_power_deltas": cur_unp_p,
                "last_error": telemetry.last_error(),
            }));
            logged_gap_reqs = cur_unp_r;
            logged_gap_pwr = cur_unp_p;
        }

        // Once a write fails during shutdown, stop blocking on SQLite and tally all remaining
        // queued messages into the gap counters so shutdown finishes promptly.
        if let Some(ref err_msg) = shutdown_failed_err {
            if !reqs.is_empty() {
                telemetry.record_dropped_requests(reqs.len() as u64, err_msg);
            }
            if power_delta_count > 0 {
                telemetry.record_dropped_power(power_delta_count, err_msg);
            }
            if let Some(pq) = query_opt {
                let _ = pq.reply.send(Err(format!("stats db shutting down: {err_msg}")));
            }
            continue;
        }

        if !reqs.is_empty() || !power_map.is_empty() || !cov_map.is_empty() || !b10_map.is_empty() {
            let power_slice: Vec<PowerMinuteDelta> = power_map.into_values().collect();
            let cov_slice: Vec<CoverageMinuteDelta> = cov_map
                .into_iter()
                .map(|(minute_ts, measured_s)| CoverageMinuteDelta {
                    minute_ts,
                    measured_s,
                })
                .collect();
            let b10_slice: Vec<Power10sDelta> = b10_map.into_values().collect();
            let (snap_r, snap_p, snap_bf, snap_ts) = telemetry.snapshot_unpersisted();
            match commit_write_batch(
                &mut conn,
                &reqs,
                &power_slice,
                &cov_slice,
                &b10_slice,
                snap_r,
                snap_p,
                snap_bf,
                snap_ts,
            ) {
                Ok(()) => {
                    telemetry.mark_persisted(snap_r, snap_p, snap_bf);
                    logged_gap_reqs = logged_gap_reqs.saturating_sub(snap_r);
                    logged_gap_pwr = logged_gap_pwr.saturating_sub(snap_p);
                }
                Err(err) => {
                    let err_s = err.to_string();
                    if !reqs.is_empty() {
                        telemetry.record_dropped_requests(reqs.len() as u64, &err_s);
                    }
                    if power_delta_count > 0 {
                        telemetry.record_dropped_power(power_delta_count, &err_s);
                    }
                    if reqs.is_empty() && power_delta_count == 0 {
                        telemetry.record_write_error(&err_s);
                    }
                    emit_structured_log(&json!({
                        "event": "stats_db_write_error",
                        "error": err_s,
                        "dropped_requests": reqs.len(),
                        "dropped_power_deltas": power_delta_count,
                    }));
                    if shutting_down.load(Ordering::Acquire) {
                        shutdown_failed_err = Some(err_s);
                    }
                }
            }
        }

        // Run or retry any pending JSONL backfill paths (interruptible on shutdown).
        if !pending_backfill.is_empty() {
            let mut still_pending: Vec<PathBuf> = Vec::new();
            let mut had_error: Option<String> = None;
            for path in std::mem::take(&mut pending_backfill) {
                if shutting_down.load(Ordering::Acquire) {
                    still_pending.push(path);
                    had_error = Some("backfill interrupted by shutdown".to_string());
                    continue;
                }
                match import_jsonl_backfill(&mut conn, &path, &shutting_down) {
                    Ok(()) => {}
                    Err(err) => {
                        telemetry.record_backfill_incomplete(&err);
                        emit_structured_log(&json!({
                            "event": "stats_db_backfill_failed",
                            "path": path.to_string_lossy(),
                            "error": err,
                        }));
                        still_pending.push(path);
                        had_error = Some(err);
                    }
                }
            }
            pending_backfill = still_pending;
            if let Some(err) = had_error {
                // Best-effort immediate meta commit; if DB is still locked,
                // unpersisted_backfill_incomplete remains true and commits on next recovery tx.
                let _ = persist_unpersisted_gaps(&mut conn, &telemetry);
                if shutting_down.load(Ordering::Acquire) && shutdown_failed_err.is_none() {
                    shutdown_failed_err = Some(err);
                }
            } else {
                // All pending backfill paths succeeded: clear backfill_incomplete in a checked tx.
                match conn.transaction().and_then(|tx| {
                    write_gap_meta_tx(&tx, 0, 0, Some(false), 0)?;
                    tx.commit()
                }) {
                    Ok(()) => {
                        telemetry
                            .unpersisted_backfill_incomplete
                            .store(false, Ordering::Release);
                    }
                    Err(err) => {
                        telemetry.record_write_error(&err.to_string());
                    }
                }
            }
        }

        if let Some(pq) = query_opt {
            // Opportunistically persist any unpersisted gap counters before serving a query
            // so recovered outages survive restarts even when traffic goes idle.
            if let Err(err) = persist_unpersisted_gaps(&mut conn, &telemetry) {
                telemetry.record_write_error(&err.to_string());
            }
            let res = execute_history_query(&conn, &pq.query, pq.electricity_usd_per_kwh, &telemetry);
            let _ = pq.reply.send(res);
        }
    }

    if shutdown_failed_err.is_none() {
        let _ = conn.busy_timeout(Duration::from_millis(100));
        if !pending_backfill.is_empty() {
            let msg = format!(
                "backfill did not complete before shutdown ({} path(s) pending)",
                pending_backfill.len()
            );
            telemetry.record_backfill_incomplete(&msg);
            shutdown_failed_err = Some(msg);
        }
        if let Err(err) = persist_unpersisted_gaps(&mut conn, &telemetry) {
            let err_s = err.to_string();
            telemetry.record_write_error(&err_s);
            if shutdown_failed_err.is_none() {
                shutdown_failed_err = Some(err_s);
            }
        }
    }

    match shutdown_failed_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
fn commit_write_batch(
    conn: &mut Connection,
    reqs: &[RequestStatsRow],
    power: &[PowerMinuteDelta],
    coverage: &[CoverageMinuteDelta],
    power_10s: &[Power10sDelta],
    gap_reqs: u64,
    gap_pwr: u64,
    backfill_incomplete: bool,
    last_gap_ts: u64,
) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    write_batch_in_tx(&tx, reqs, power, coverage, power_10s)?;
    write_gap_meta_tx(
        &tx,
        gap_reqs,
        gap_pwr,
        if backfill_incomplete { Some(true) } else { None },
        last_gap_ts,
    )?;
    tx.commit()
}

fn write_batch_in_tx(
    tx: &rusqlite::Transaction<'_>,
    reqs: &[RequestStatsRow],
    power: &[PowerMinuteDelta],
    coverage: &[CoverageMinuteDelta],
    power_10s: &[Power10sDelta],
) -> rusqlite::Result<()> {
    if !reqs.is_empty() {
        let mut stmt = tx.prepare_cached(
            "INSERT OR REPLACE INTO requests (
                id, ts_start, ts_end, method, path, model, swarm, member, session_id, sticky_key,
                ua, group_name, mode, status, is_error, prompt_tokens, cached_tokens,
                completion_tokens, ttfb_ms, ttft_ms, dur_ms, total_ms, bytes_in, bytes_out,
                active_wh, prompt_tokens_incomplete, provenance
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
                r.provenance.as_str(),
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

    if !power_10s.is_empty() {
        let mut stmt = tx.prepare_cached(
            "INSERT INTO power_10s (bucket_ts, watts_sum, measured_s, active_wh, idle_wh)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(bucket_ts) DO UPDATE SET
                 watts_sum = watts_sum + excluded.watts_sum,
                 measured_s = MIN(10.0, measured_s + excluded.measured_s),
                 active_wh = active_wh + excluded.active_wh,
                 idle_wh = idle_wh + excluded.idle_wh",
        )?;
        let mut max_bkt = 0i64;
        for b in power_10s {
            if b.bucket_ts > max_bkt {
                max_bkt = b.bucket_ts;
            }
            stmt.execute(params![
                b.bucket_ts,
                b.watts_ws,
                b.measured_s.min(10.0),
                b.active_wh,
                b.idle_wh,
            ])?;
        }
        if max_bkt > POWER_10S_RETENTION_S {
            let cutoff = max_bkt - POWER_10S_RETENTION_S;
            tx.execute("DELETE FROM power_10s WHERE bucket_ts < ?1", params![cutoff])?;
        }
    }

    Ok(())
}

/// Read one newline-delimited byte slice up to `max_bytes` without ever allocating unboundedly.
/// Checks `shutting_down` on every buffer chunk so even a huge newline-free file interrupts promptly.
/// Returns `Ok(None)` at EOF, `Ok(Some(true))` for a complete line within `max_bytes`, or
/// `Ok(Some(false))` if the line exceeded `max_bytes` (its tail up to `\n` was discarded).
fn read_capped_line<R: BufRead>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_bytes: usize,
    shutting_down: Option<&AtomicBool>,
) -> std::io::Result<Option<bool>> {
    buf.clear();
    let mut saw_any = false;
    let mut oversized = false;
    loop {
        if shutting_down.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "backfill interrupted by shutdown",
            ));
        }
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            return Ok(if saw_any { Some(!oversized) } else { None });
        }
        saw_any = true;
        if let Some(nl_pos) = chunk.iter().position(|&b| b == b'\n') {
            if !oversized {
                if buf.len().saturating_add(nl_pos) <= max_bytes {
                    buf.extend_from_slice(&chunk[..nl_pos]);
                } else {
                    oversized = true;
                    buf.clear();
                }
            }
            reader.consume(nl_pos + 1);
            return Ok(Some(!oversized));
        }
        let len = chunk.len();
        if !oversized {
            if buf.len().saturating_add(len) <= max_bytes {
                buf.extend_from_slice(chunk);
            } else {
                oversized = true;
                buf.clear();
            }
        }
        reader.consume(len);
    }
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

/// Stable file identity across log rotation (`rename` preserves `(dev, ino)` on Unix, while
/// distinct rotated vs current files have distinct inodes).
fn file_identity_key(meta: &std::fs::Metadata, canon: &Path) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let _ = canon;
        format!("ino:{}:{}", meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        let created_ns = meta
            .created()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("path:{}:{created_ns}", canon.to_string_lossy())
    }
}

fn legacy_v1_id(
    ts_start: f64,
    ts_end: f64,
    path: &str,
    bytes_in: u64,
    bytes_out: u64,
    sticky_key: Option<&str>,
) -> String {
    let mut h = Sha256::new();
    h.update(format!(
        "legacy:{ts_start:.6}:{ts_end:.6}:{path}:{bytes_in}:{bytes_out}:{}",
        sticky_key.unwrap_or("")
    ));
    let digest = h.finalize();
    hex::encode(&digest[..8])
}

fn import_jsonl_backfill(
    conn: &mut Connection,
    path: &Path,
    shutting_down: &AtomicBool,
) -> Result<(), String> {
    let mut rotated = OsString::from(path.as_os_str());
    rotated.push(".1");
    let sources = [PathBuf::from(rotated), path.to_path_buf()];

    let mut to_import: Vec<(PathBuf, String, String, String)> = Vec::new();
    for src in &sources {
        let meta = match std::fs::metadata(src) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("stat {} failed: {e}", src.display())),
        };
        let canon = std::fs::canonicalize(src).unwrap_or_else(|_| src.clone());
        let sig_key = format!("backfill_v4_sig:{}", canon.to_string_lossy());
        let cur_sig = file_backfill_sig(&meta);
        let file_id = file_identity_key(&meta, &canon);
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
        to_import.push((src.clone(), sig_key, cur_sig, file_id));
    }

    if to_import.is_empty() {
        return Ok(());
    }

    let mut skipped_lines: u64 = 0;
    let tx = conn
        .transaction()
        .map_err(|e| format!("backfill begin tx error: {e}"))?;
    {
        let mut find_old_stmt = tx
            .prepare("SELECT active_wh FROM requests WHERE id = ?1")
            .map_err(|e| format!("backfill old-id lookup prepare error: {e}"))?;
        let mut del_old_stmt = tx
            .prepare("DELETE FROM requests WHERE id = ?1")
            .map_err(|e| format!("backfill old-id delete prepare error: {e}"))?;
        let mut stmt = tx
            .prepare(
                "INSERT INTO requests (
                    id, ts_start, ts_end, method, path, model, swarm, member, session_id, sticky_key,
                    ua, group_name, mode, status, is_error, prompt_tokens, cached_tokens,
                    completion_tokens, ttfb_ms, ttft_ms, dur_ms, total_ms, bytes_in, bytes_out,
                    active_wh, prompt_tokens_incomplete, provenance
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10,
                    ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                    ?18, ?19, ?20, ?21, ?22, ?23, ?24,
                    ?25, ?26, 'backfill'
                )
                ON CONFLICT(id) DO UPDATE SET
                    model = COALESCE(requests.model, excluded.model),
                    swarm = COALESCE(requests.swarm, excluded.swarm),
                    member = COALESCE(requests.member, excluded.member),
                    session_id = COALESCE(requests.session_id, excluded.session_id),
                    prompt_tokens = CASE
                        WHEN excluded.prompt_tokens_incomplete = 0 AND excluded.prompt_tokens IS NOT NULL THEN excluded.prompt_tokens
                        WHEN requests.provenance = 'live' THEN requests.prompt_tokens
                        WHEN requests.provenance = 'backfill' AND excluded.prompt_tokens IS NOT NULL THEN excluded.prompt_tokens
                        WHEN requests.provenance = 'unknown' AND excluded.prompt_tokens IS NOT NULL AND (
                            requests.prompt_tokens IS NULL
                            OR requests.prompt_tokens < excluded.prompt_tokens
                            OR (requests.prompt_tokens = excluded.prompt_tokens AND requests.active_wh IS NULL AND COALESCE(excluded.cached_tokens, 0) > 0)
                        ) THEN excluded.prompt_tokens
                        ELSE requests.prompt_tokens
                    END,
                    cached_tokens = CASE
                        WHEN excluded.prompt_tokens_incomplete = 0 AND excluded.prompt_tokens IS NOT NULL THEN COALESCE(excluded.cached_tokens, requests.cached_tokens)
                        WHEN requests.provenance = 'live' THEN requests.cached_tokens
                        WHEN requests.provenance = 'backfill' AND excluded.prompt_tokens IS NOT NULL THEN COALESCE(excluded.cached_tokens, requests.cached_tokens)
                        WHEN requests.provenance = 'unknown' AND excluded.prompt_tokens IS NOT NULL AND (
                            requests.prompt_tokens IS NULL
                            OR requests.prompt_tokens < excluded.prompt_tokens
                            OR (requests.prompt_tokens = excluded.prompt_tokens AND requests.active_wh IS NULL AND COALESCE(excluded.cached_tokens, 0) > 0)
                        ) THEN COALESCE(excluded.cached_tokens, requests.cached_tokens)
                        ELSE requests.cached_tokens
                    END,
                    prompt_tokens_incomplete = CASE
                        WHEN excluded.prompt_tokens_incomplete = 0 AND excluded.prompt_tokens IS NOT NULL THEN 0
                        WHEN requests.provenance = 'live' THEN requests.prompt_tokens_incomplete
                        WHEN requests.provenance = 'backfill' AND excluded.prompt_tokens IS NOT NULL THEN excluded.prompt_tokens_incomplete
                        WHEN requests.provenance = 'unknown' AND excluded.prompt_tokens IS NOT NULL AND (
                            requests.prompt_tokens IS NULL
                            OR requests.prompt_tokens < excluded.prompt_tokens
                            OR (requests.prompt_tokens = excluded.prompt_tokens AND requests.active_wh IS NULL AND COALESCE(excluded.cached_tokens, 0) > 0)
                        ) THEN excluded.prompt_tokens_incomplete
                        ELSE requests.prompt_tokens_incomplete
                    END,
                    provenance = CASE
                        WHEN requests.provenance = 'live' THEN 'live'
                        WHEN requests.provenance = 'unknown' AND excluded.prompt_tokens IS NOT NULL AND (
                            excluded.prompt_tokens_incomplete = 0
                            OR requests.prompt_tokens IS NULL
                            OR requests.prompt_tokens < excluded.prompt_tokens
                            OR (requests.prompt_tokens = excluded.prompt_tokens AND requests.active_wh IS NULL AND COALESCE(excluded.cached_tokens, 0) > 0)
                        ) THEN 'backfill'
                        ELSE requests.provenance
                    END,
                    completion_tokens = COALESCE(excluded.completion_tokens, requests.completion_tokens),
                    active_wh = COALESCE(requests.active_wh, excluded.active_wh)",
            )
            .map_err(|e| format!("backfill prepare error: {e}"))?;

        for (src, _, _, file_id) in &to_import {
            let file =
                File::open(src).map_err(|e| format!("open {} failed: {e}", src.display()))?;
            let mut reader = BufReader::new(file);
            let mut line_buf = Vec::new();
            let mut line_no: u64 = 0;
            loop {
                match read_capped_line(
                    &mut reader,
                    &mut line_buf,
                    MAX_BACKFILL_LINE_BYTES,
                    Some(shutting_down),
                )
                .map_err(|e| format!("read {} failed: {e}", src.display()))?
                {
                    None => break,
                    Some(false) => {
                        line_no += 1;
                        skipped_lines += 1;
                        continue;
                    }
                    Some(true) => {}
                }
                line_no += 1;
                let Ok(text) = std::str::from_utf8(&line_buf) else {
                    skipped_lines += 1;
                    continue;
                };
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(trimmed) else {
                    skipped_lines += 1;
                    continue;
                };
                let Some(mut row) = parse_jsonl_row(&obj, Some((file_id.as_str(), line_no, trimmed)))
                else {
                    continue;
                };
                // Seamless upgrade for ID-less rows previously imported under the v1 16-hex ID:
                // migrate the old row into the new `(file_id, line_no, raw_line)` key so re-import
                // never duplicates previously backfilled ID-less rows.
                if non_empty_opt(obj.get("id").and_then(|v| v.as_str())).is_none() {
                    let old_id = legacy_v1_id(
                        row.ts_start,
                        row.ts_end,
                        &row.path,
                        row.bytes_in,
                        row.bytes_out,
                        row.sticky_key.as_deref(),
                    );
                    if old_id != row.id {
                        if let Ok(Some(old_wh)) = find_old_stmt
                            .query_row(params![&old_id], |r| r.get::<_, Option<f64>>(0))
                            .optional()
                        {
                            if row.active_wh.is_none() {
                                row.active_wh = old_wh;
                            }
                            let _ = del_old_stmt.execute(params![&old_id]);
                        }
                    }
                }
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
    if skipped_lines > 0 {
        write_gap_meta_tx(
            &tx,
            skipped_lines,
            0,
            None,
            unix_now_s().max(0.0) as u64,
        )
        .map_err(|e| format!("backfill gap meta error: {e}"))?;
    }
    for (_, sig_key, cur_sig, _) in to_import {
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
    let mut row = parse_jsonl_row(obj, None)?;
    row.provenance = RowProvenance::Live;
    row.prompt_tokens_incomplete = false;
    if active_wh.is_some() {
        row.active_wh = active_wh;
    }
    Some(row)
}

fn parse_jsonl_row(
    obj: &serde_json::Map<String, Value>,
    source_line: Option<(&str, u64, &str)>,
) -> Option<RequestStatsRow> {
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
            match source_line {
                Some((file_id, line_no, raw_line)) => {
                    // Combine rotation-stable file identity (dev+ino), 1-based line number, and
                    // raw line bytes so distinct ID-less records across current and rotated logs
                    // never collide while remaining idempotent across log rotation.
                    h.update(b"fileline:");
                    h.update(file_id.as_bytes());
                    h.update(b":");
                    h.update(line_no.to_string().as_bytes());
                    h.update(b":");
                    h.update(raw_line.as_bytes());
                }
                None => {
                    h.update(b"live:");
                    if let Ok(serialized) = serde_json::to_vec(obj) {
                        h.update(&serialized);
                    }
                }
            }
            let digest = h.finalize();
            hex::encode(&digest[..12])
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
        provenance: RowProvenance::Backfill,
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
    telemetry: &GapTelemetry,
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

    let (unpersisted_r, unpersisted_p, unpersisted_bf, unpersisted_ts) =
        telemetry.snapshot_unpersisted();
    let gap_requests = read_meta_u64(conn, "gap_requests")?.saturating_add(unpersisted_r);
    let gap_power_deltas = read_meta_u64(conn, "gap_power_deltas")?.saturating_add(unpersisted_p);
    let backfill_incomplete = read_meta_u64(conn, "backfill_incomplete")? != 0 || unpersisted_bf;
    let last_gap_ts_raw = read_meta_u64(conn, "last_gap_ts")?.max(unpersisted_ts);
    let last_gap_ts = if last_gap_ts_raw > 0 {
        Some(last_gap_ts_raw as f64)
    } else {
        None
    };
    let write_errors = telemetry.write_errors.load(Ordering::Relaxed);
    let last_write_error = telemetry.last_error();
    let persistence_complete =
        gap_requests == 0 && gap_power_deltas == 0 && !backfill_incomplete && write_errors == 0;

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
            {TOKEN_BUCKETS_SQL},
            {KNOWN_CACHE_PROMPT_SQL},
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
            "gap_requests": gap_requests,
            "gap_power_deltas": gap_power_deltas,
            "last_gap_ts": last_gap_ts,
            "last_write_error": last_write_error,
            "persistence_complete": persistence_complete,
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
            {TOKEN_BUCKETS_SQL},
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

    // Power series overlay:
    // - For bucket_s < 60 (5m = 10s, 15m = 30s), read real 10-second buckets from `power_10s`
    //   so unmeasured 10s intervals never invent watts by expanding a 1-minute aggregate.
    // - For bucket_s >= 60 (1h..lifetime), aggregate `power_minutes` + `power_minute_coverage`,
    //   prorating any partial boundary minute and returning NULL avg_watts for ambiguous legacy
    //   partial multi-node minutes lacking a coverage row.
    if bucket_s < 60 {
        let p10_sql = format!(
            "SELECT
                CAST(bucket_ts / {bucket_s} AS INTEGER) * {bucket_s} AS bkt,
                SUM(active_wh),
                SUM(idle_wh),
                SUM(watts_sum),
                SUM(measured_s)
             FROM power_10s
             WHERE bucket_ts >= ?1
             GROUP BY bkt"
        );
        let mut p10_stmt = conn
            .prepare(&p10_sql)
            .map_err(|e| format!("power_10s series prepare error: {e}"))?;
        let p10_rows = p10_stmt
            .query_map(params![start_bucket], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, f64>(1)?,
                    r.get::<_, f64>(2)?,
                    r.get::<_, f64>(3)?,
                    r.get::<_, f64>(4)?,
                ))
            })
            .map_err(|e| format!("power_10s series query error: {e}"))?;
        for r in p10_rows {
            let (bkt, act_wh, idle_wh, wsum, meas_s) =
                r.map_err(|e| format!("power_10s series row error: {e}"))?;
            if let Some(entry) = buckets.get_mut(&bkt) {
                entry.cluster_active_wh += act_wh;
                entry.cluster_idle_wh += idle_wh;
                entry.has_cluster_power = true;
                entry.watts_ws += wsum;
                entry.measured_s += meas_s;
            }
        }
    } else {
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
        let mut collect_power =
            |minute_ts: i64, act_wh: f64, idle_wh: f64, wsum: f64, cov_s: Option<f64>| {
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
            {TOKEN_BUCKETS_SQL},
            {KNOWN_CACHE_PROMPT_SQL},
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
    // 1. Fetch the top 100 swarms first so member and model sub-queries are strictly bounded.
    let sql = format!(
        "SELECT
            swarm,
            COUNT(DISTINCT member),
            COUNT(DISTINCT COALESCE(session_id, sticky_key)),
            COUNT(*),
            SUM(CASE WHEN is_error != 0 THEN 1 ELSE 0 END),
            SUM(COALESCE(prompt_tokens, 0)),
            {TOKEN_BUCKETS_SQL},
            {KNOWN_CACHE_PROMPT_SQL},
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
    struct SwarmRow {
        sw: String,
        members_cnt: i64,
        sessions_cnt: i64,
        reqs: i64,
        errs: i64,
        prompt: i64,
        cached: i64,
        uncached: i64,
        unknown_cache: i64,
        known_prompt: i64,
        comp: i64,
        dec_tok: i64,
        dec_s: f64,
        wh: Option<f64>,
        first_ts: f64,
        last_ts: f64,
    }
    let swarms: Vec<SwarmRow> = {
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| format!("by_swarm prepare error: {e}"))?;
        let rows = stmt
            .query_map(params_vec, |row| {
                let wh_raw: f64 = row.get::<_, Option<f64>>(13)?.unwrap_or(0.0);
                let wh_cnt: i64 = row.get::<_, Option<i64>>(14)?.unwrap_or(0);
                Ok(SwarmRow {
                    sw: row.get(0)?,
                    members_cnt: row.get::<_, Option<i64>>(1)?.unwrap_or(0),
                    sessions_cnt: row.get::<_, Option<i64>>(2)?.unwrap_or(0),
                    reqs: row.get::<_, Option<i64>>(3)?.unwrap_or(0),
                    errs: row.get::<_, Option<i64>>(4)?.unwrap_or(0),
                    prompt: row.get::<_, Option<i64>>(5)?.unwrap_or(0),
                    cached: row.get::<_, Option<i64>>(6)?.unwrap_or(0),
                    uncached: row.get::<_, Option<i64>>(7)?.unwrap_or(0),
                    unknown_cache: row.get::<_, Option<i64>>(8)?.unwrap_or(0),
                    known_prompt: row.get::<_, Option<i64>>(9)?.unwrap_or(0),
                    comp: row.get::<_, Option<i64>>(10)?.unwrap_or(0),
                    dec_tok: row.get::<_, Option<i64>>(11)?.unwrap_or(0),
                    dec_s: row.get::<_, Option<f64>>(12)?.unwrap_or(0.0),
                    wh: if wh_cnt > 0 { Some(wh_raw) } else { None },
                    first_ts: row.get::<_, Option<f64>>(15)?.unwrap_or(0.0),
                    last_ts: row.get::<_, Option<f64>>(16)?.unwrap_or(0.0),
                })
            })
            .map_err(|e| format!("by_swarm query error: {e}"))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("by_swarm row error: {e}"))?
    };

    if swarms.is_empty() {
        return Ok(Vec::new());
    }

    // 2. For each of the <=100 swarms, fetch <=50 top members and <=50 distinct models cleanly
    //    (avoiding unbounded member allocation and avoiding delimiter-splitting commas in model names).
    let member_sql = format!(
        "SELECT
            member,
            COUNT(*),
            SUM(CASE WHEN is_error != 0 THEN 1 ELSE 0 END),
            SUM(COALESCE(prompt_tokens, 0)),
            {TOKEN_BUCKETS_SQL},
            {KNOWN_CACHE_PROMPT_SQL},
            SUM(COALESCE(completion_tokens, 0)),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN completion_tokens ELSE 0 END),
            SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN (dur_ms - ttft_ms) / 1000.0 ELSE 0.0 END),
            SUM(COALESCE(active_wh, 0.0)),
            SUM(CASE WHEN active_wh IS NOT NULL THEN 1 ELSE 0 END),
            MIN(ts_start),
            MAX(ts_end),
            COUNT(DISTINCT COALESCE(session_id, sticky_key))
         FROM requests
         WHERE {where_sql} AND swarm = ?
         GROUP BY member
         ORDER BY (SUM(COALESCE(prompt_tokens, 0)) + SUM(COALESCE(completion_tokens, 0))) DESC, COUNT(*) DESC
         LIMIT {MAX_SWARM_MEMBERS_PER_ROW}"
    );
    let models_sql = format!(
        "SELECT DISTINCT model
         FROM requests
         WHERE {where_sql} AND swarm = ? AND model IS NOT NULL
         ORDER BY model ASC
         LIMIT {MAX_SWARM_MODELS_PER_ROW}"
    );
    let mut member_stmt = conn
        .prepare(&member_sql)
        .map_err(|e| format!("by_swarm member prepare error: {e}"))?;
    let mut models_stmt = conn
        .prepare(&models_sql)
        .map_err(|e| format!("by_swarm models prepare error: {e}"))?;

    let mut out = Vec::with_capacity(swarms.len());
    for s in swarms {
        let mut sw_params: Vec<&dyn ToSql> = Vec::with_capacity(params_vec.len() + 1);
        sw_params.extend_from_slice(params_vec);
        sw_params.push(&s.sw);

        let models: Vec<String> = models_stmt
            .query_map(sw_params.as_slice(), |row| row.get::<_, String>(0))
            .map_err(|e| format!("by_swarm models query error: {e}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("by_swarm models row error: {e}"))?;

        let members: Vec<Value> = member_stmt
            .query_map(sw_params.as_slice(), |row| {
                let mbr: Option<String> = row.get(0)?;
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
                let first_ts: f64 = row.get::<_, Option<f64>>(13)?.unwrap_or(0.0);
                let last_ts: f64 = row.get::<_, Option<f64>>(14)?.unwrap_or(0.0);
                let sessions_cnt: i64 = row.get::<_, Option<i64>>(15)?.unwrap_or(0);
                let wh = if wh_cnt > 0 { Some(wh_raw) } else { None };
                Ok(json!({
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
                }))
            })
            .map_err(|e| format!("by_swarm member query error: {e}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("by_swarm member row error: {e}"))?;

        out.push(json!({
            "swarm": s.sw,
            "models": models,
            "members_count": s.members_cnt,
            "sessions_count": s.sessions_cnt,
            "requests": s.reqs,
            "errors": s.errs,
            "prompt_tokens": s.prompt,
            "cached_tokens": s.cached,
            "uncached_tokens": s.uncached,
            "unknown_cache_tokens": s.unknown_cache,
            "completion_tokens": s.comp,
            "total_tokens": s.prompt + s.comp,
            "cache_hit_rate": if s.known_prompt > 0 { Some(s.cached as f64 / s.known_prompt as f64) } else { None },
            "decode_tps": if s.dec_s > 0.0 && s.dec_tok > 0 { Some(s.dec_tok as f64 / s.dec_s) } else { None },
            "attributed_active_wh": s.wh,
            "est_usd": s.wh.map(|w| (w / 1000.0) * rate),
            "first_ts": s.first_ts,
            "last_ts": s.last_ts,
            "members": members,
        }));
    }
    Ok(out)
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
            {TOKEN_BUCKETS_SQL},
            {KNOWN_CACHE_PROMPT_SQL},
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
             LIMIT 250"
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
            provenance: RowProvenance::Live,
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
    fn legacy_anthropic_backfill_handles_live_backfill_and_migrated_unknown_provenance() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("legacy.jsonl");
        let db_path = dir.path().join("stats.db");

        // Pre-populate DB with all 4 provenance / migration shapes:
        // 1) "anth-live": provenance='live', exact prompt=1000, cached=0 -> must remain exact & complete
        // 2) "anth-unk-null": provenance='unknown', prompt=NULL (Round-3 DB) -> must upgrade to 1500 incomplete
        // 3) "anth-unk-v1": provenance='unknown', prompt=1000 (Round-1 DB) -> must upgrade to 1500 incomplete
        // 4) "anth-unk-live": provenance='unknown', prompt=1500, active_wh=0.05 (Round-1 live) -> preserved complete
        {
            let conn = open_and_init_db(Some(&db_path)).unwrap();
            conn.execute(
                "INSERT INTO requests (id, ts_start, ts_end, method, path, model, status, is_error, prompt_tokens, cached_tokens, completion_tokens, bytes_in, bytes_out, active_wh, prompt_tokens_incomplete, provenance)
                 VALUES
                   ('anth-live',     1794593800.0, 1794593802.0, 'POST', '/v1/messages', 'claude-x', 200, 0, 1000, 0,    20, 100, 200, 0.08, 0, 'live'),
                   ('anth-unk-null', 1794593810.0, 1794593812.0, 'POST', '/v1/messages', 'claude-x', 200, 0, NULL, NULL, 25, 100, 200, NULL, 0, 'unknown'),
                   ('anth-unk-v1',   1794593820.0, 1794593822.0, 'POST', '/v1/messages', 'claude-x', 200, 0, 1000, 500,  30, 100, 200, NULL, 0, 'unknown'),
                   ('anth-unk-live', 1794593830.0, 1794593832.0, 'POST', '/v1/messages', 'claude-x', 200, 0, 1500, 500,  35, 100, 200, 0.05, 0, 'unknown')",
                [],
            )
            .unwrap();
        }

        // JSONL contains all 4 rows without cache_creation_tokens or stats_prompt_tokens
        std::fs::write(
            &log_path,
            concat!(
                r#"{"id":"anth-live","ts_start":1794593800.0,"ts_end":1794593802.0,"model":"claude-x","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/messages","key":"k1","prompt_tokens":1000,"cached_tokens":0,"completion_tokens":20}"#,
                "\n",
                r#"{"id":"anth-unk-null","ts_start":1794593810.0,"ts_end":1794593812.0,"model":"claude-x","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/messages","key":"k2","prompt_tokens":1000,"cached_tokens":500,"completion_tokens":25}"#,
                "\n",
                r#"{"id":"anth-unk-v1","ts_start":1794593820.0,"ts_end":1794593822.0,"model":"claude-x","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/messages","key":"k3","prompt_tokens":1000,"cached_tokens":500,"completion_tokens":30}"#,
                "\n",
                r#"{"id":"anth-unk-live","ts_start":1794593830.0,"ts_end":1794593832.0,"model":"claude-x","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/messages","key":"k4","prompt_tokens":1000,"cached_tokens":500,"completion_tokens":35}"#,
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
                now: 1_794_595_000.0,
            })
            .unwrap();
        assert_eq!(rep["summary"]["requests"], 4);
        // 1000 + 1500 + 1500 + 1500 = 5500
        assert_eq!(rep["summary"]["prompt_tokens"], 5500);
        // Only anth-unk-null and anth-unk-v1 are incomplete (2); anth-live and anth-unk-live stay complete!
        assert_eq!(rep["summary"]["incomplete_prompt_requests"], 2);
        assert_eq!(rep["summary"]["prompt_tokens_complete"], false);
        // Complete rows: anth-live (0 cached / 1000) + anth-unk-live (500 cached / 1500) -> 500/2500 = 0.2
        assert_eq!(rep["summary"]["cached_tokens"], 500);
        assert_eq!(rep["summary"]["uncached_tokens"], 2000);
        assert_eq!(rep["summary"]["unknown_cache_tokens"], 3000);
        assert!((rep["summary"]["cache_hit_rate"].as_f64().unwrap() - 0.2).abs() < 1e-6);
        assert!(
            (rep["summary"]["attributed_active_wh"].as_f64().unwrap() - 0.13).abs() < 1e-6,
            "re-backfill must preserve existing active_wh"
        );

        // Verify time-series chart agrees 100% with summary on incomplete rows!
        let series = rep["series"].as_array().unwrap();
        let chart_cached: i64 = series.iter().map(|b| b["cached_tokens"].as_i64().unwrap_or(0)).sum();
        let chart_uncached: i64 = series.iter().map(|b| b["uncached_tokens"].as_i64().unwrap_or(0)).sum();
        let chart_unknown: i64 = series.iter().map(|b| b["unknown_cache_tokens"].as_i64().unwrap_or(0)).sum();
        assert_eq!(chart_cached, 500, "chart must match summary cached_tokens");
        assert_eq!(chart_uncached, 2000, "chart must match summary uncached_tokens");
        assert_eq!(chart_unknown, 3000, "chart must classify incomplete rows as unknown_cache_tokens");
        store.shutdown();
    }

    #[test]
    fn out_of_order_finish_after_power_tick_never_rolls_settlement_backwards() {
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
        store.begin_request("r1", vec!["studio1".to_string()], t0);
        store.begin_request("r2", vec!["studio1".to_string()], t0);
        // 1 Hz tick settles [t0, t0 + 1.0]: r1 = 0.05 Wh, r2 = 0.05 Wh
        store.record_power_tick(
            t0 + 1.0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0,
                active: true,
            }],
        );
        // Delayed finish_request_energy with earlier ts_end (t0 + 0.8 < t0 + 1.0) must NOT roll last_attr_ts backwards
        let wh1 = store.finish_request_energy("r1", t0 + 0.8).unwrap();
        assert!((wh1 - 0.05).abs() < 1e-6, "got {wh1}");

        // Next tick at t0 + 2.0 must settle exactly 1.0s (0.10 Wh) to r2, NOT 1.2s (0.12 Wh)!
        store.record_power_tick(
            t0 + 2.0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0,
                active: true,
            }],
        );
        let wh2 = store.finish_request_energy("r2", t0 + 2.0).unwrap();
        assert!(
            (wh2 - 0.15).abs() < 1e-6,
            "r2 must receive 0.05 + 0.10 = 0.15 Wh (never 0.17 Wh), got {wh2}"
        );
        store.shutdown();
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
    fn outage_gap_counters_persist_across_restart_and_bounded_shutdown_returns_err() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("stats.db");
        let now = 1_800_000_000.0;

        // Part 1: locked DB during shutdown finishes promptly (bounded 100ms busy_timeout) and returns Err
        {
            let store1 = StatsStore::open(Some(&db_path), 0.15).unwrap();
            let locker = Connection::open(&db_path).unwrap();
            locker.execute_batch("BEGIN EXCLUSIVE;").unwrap();

            for i in 0..10 {
                store1.record_request(sample_row(
                    &format!("locked-{i}"),
                    now - 1.0,
                    Some("ds4.1"),
                    None,
                    None,
                    Some("sess-1"),
                    1_000,
                    Some(500),
                    50,
                    None,
                ));
            }
            let t_start = std::time::Instant::now();
            let res = store1.shutdown_checked();
            assert!(res.is_err(), "shutdown_checked must return Err when DB is locked");
            assert!(
                t_start.elapsed() < Duration::from_secs(6),
                "shutdown must remain bounded and not multiply 5s busy_timeout across batches"
            );
            locker.execute_batch("ROLLBACK;").unwrap();
        }

        // Part 2: simulate an outage while running, then recover with only a read query -> gap persists in meta across restart
        {
            let store2 = StatsStore::open(Some(&db_path), 0.15).unwrap();
            // Simulate a dropped request recorded during an outage
            store2.telemetry.record_dropped_requests(3, "simulated disk full");
            store2.telemetry.record_dropped_power(2, "simulated disk full");

            // Opportunistic gap persistence on read query (even with zero new writes)
            let rep2 = store2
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
            assert_eq!(rep2["coverage"]["persistence_complete"], false);
            assert_eq!(rep2["coverage"]["gap_requests"], 3);
            assert_eq!(rep2["coverage"]["gap_power_deltas"], 2);
            assert!(rep2["coverage"]["last_gap_ts"].as_f64().is_some());
            store2.shutdown_checked().unwrap();
        }

        // Part 3: Reopen a fresh StatsStore -> persisted meta gap counters survive restart!
        {
            let store3 = StatsStore::open(Some(&db_path), 0.15).unwrap();
            let rep3 = store3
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
            assert_eq!(rep3["coverage"]["persistence_complete"], false);
            assert_eq!(rep3["coverage"]["gap_requests"], 3);
            assert_eq!(rep3["coverage"]["gap_power_deltas"], 2);
            assert!(rep3["coverage"]["last_gap_ts"].as_f64().is_some());
            store3.shutdown_checked().unwrap();
        }
    }

    #[test]
    fn returning_node_does_not_bill_unsampled_gap_and_older_tick_preserves_last_watts() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let m0 = 1_800_000_000.0;
        // t=1: A@100W; t=2..4: B@100W only; t=5: A@100W + B@100W -> total 600 Ws / 5s = 120W in minute m0
        store.record_power_tick(
            m0 + 1.0,
            &[NodePowerSample {
                node: "A".to_string(),
                watts: 100.0,
                active: true,
            }],
        );
        for s in 2..5 {
            store.record_power_tick(
                m0 + s as f64,
                &[NodePowerSample {
                    node: "B".to_string(),
                    watts: 100.0,
                    active: true,
                }],
            );
        }
        store.record_power_tick(
            m0 + 5.0,
            &[
                NodePowerSample {
                    node: "A".to_string(),
                    watts: 100.0,
                    active: true,
                },
                NodePowerSample {
                    node: "B".to_string(),
                    watts: 100.0,
                    active: true,
                },
            ],
        );
        // Out-of-order older tick at t=4.0 with 999W must NOT overwrite last_watts or add watts
        store.record_power_tick(
            m0 + 4.0,
            &[NodePowerSample {
                node: "A".to_string(),
                watts: 999.0,
                active: true,
            }],
        );

        // Request finishing at t=6.0 settles using 100W (NOT 999W)
        store.begin_request("r1", vec!["A".to_string()], m0 + 5.0);
        let wh = store.finish_request_energy("r1", m0 + 6.0).unwrap();
        assert!((wh - (100.0 / 3600.0)).abs() < 1e-6, "got {wh}");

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
            .expect("minute bucket");
        let avg_w = bucket["avg_watts"].as_f64().unwrap();
        assert!(
            (avg_w - 120.0).abs() < 1.0,
            "expected 600 Ws / 5s = 120W, got {avg_w}"
        );
        store.shutdown();
    }

    #[test]
    fn minute_boundary_tick_places_active_energy_only_in_active_minute() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let m0 = 1_800_000_000.0; // exact minute boundary
        // Seed tick at m0 + 59.0 (minute 0)
        store.record_power_tick(
            m0 + 59.0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0,
                active: false,
            }],
        );
        // Request active ONLY during [m0 + 60.0, m0 + 61.0] (minute 1)
        store.begin_request("r-m1", vec!["studio1".to_string()], m0 + 60.0);
        // Next tick arrives at m0 + 61.0 spanning [59.0, 61.0] across minute 0 and minute 1
        store.record_power_tick(
            m0 + 61.0,
            &[NodePowerSample {
                node: "studio1".to_string(),
                watts: 360.0,
                active: true,
            }],
        );
        let rep = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::H1,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                now: m0 + 125.0,
            })
            .unwrap();
        let series = rep["series"].as_array().unwrap();
        let b0 = series.iter().find(|b| b["ts"].as_i64() == Some(m0 as i64)).unwrap();
        let b1 = series.iter().find(|b| b["ts"].as_i64() == Some((m0 + 60.0) as i64)).unwrap();
        assert!(
            b0["cluster_active_wh"].as_f64().unwrap().abs() < 1e-6,
            "minute 0 had zero active time, got {:?}",
            b0["cluster_active_wh"]
        );
        assert!(
            (b1["cluster_active_wh"].as_f64().unwrap() - 0.10).abs() < 1e-6,
            "minute 1 had 1.0s active @ 360W = 0.10 Wh, got {:?}",
            b1["cluster_active_wh"]
        );
        assert!(
            b1["cluster_idle_wh"].as_f64().unwrap().abs() < 1e-6,
            "minute 1 had zero idle time, got {:?}",
            b1["cluster_idle_wh"]
        );
        store.shutdown();
    }

    #[test]
    fn short_window_5m_chart_never_invents_power_in_unmeasured_10s_buckets() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let m0 = 1_800_000_000.0;
        // Sample ONLY seconds 0..10 of minute m0
        for s in 0..10 {
            store.record_power_tick(
                m0 + s as f64 + 0.5,
                &[NodePowerSample {
                    node: "studio1".to_string(),
                    watts: 100.0,
                    active: true,
                }],
            );
        }
        let rep = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::M5,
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
        let b0 = series.iter().find(|b| b["ts"].as_i64() == Some(m0 as i64)).unwrap();
        assert!((b0["avg_watts"].as_f64().unwrap() - 100.0).abs() < 1.0);
        for offset in [10, 20, 30, 40, 50] {
            let b = series
                .iter()
                .find(|b| b["ts"].as_i64() == Some(m0 as i64 + offset))
                .unwrap();
            assert_eq!(
                b["avg_watts"],
                Value::Null,
                "unmeasured 10s bucket +{offset}s must be null, not expanded from minute aggregate"
            );
        }
        store.shutdown();
    }

    #[test]
    fn backfill_tolerates_invalid_utf8_and_distinct_idless_rows_and_commas_in_models() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("mixed.jsonl");
        let db_path = dir.path().join("stats.db");
        let mut bytes = Vec::new();
        bytes.extend_from_slice(
            br#"{"ts_start":1794593907.0,"ts_end":1794593908.0,"model":"model,a","swarm":"sw1","member":"m1","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/chat/completions","key":"k1","prompt_tokens":1000,"cached_tokens":500,"completion_tokens":50}"#,
        );
        bytes.push(b'\n');
        // Corrupt non-UTF8 line in the middle must be skipped without rolling back valid rows
        bytes.extend_from_slice(&[0xff, 0xfe, b'{', b'b', b'a', b'd', b'\n']);
        // Distinct ID-less record with identical timestamp/path/bytes/key but different tokens
        bytes.extend_from_slice(
            br#"{"ts_start":1794593907.0,"ts_end":1794593908.0,"model":"model,a","swarm":"sw1","member":"m1","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/chat/completions","key":"k1","prompt_tokens":2000,"cached_tokens":1500,"completion_tokens":75}"#,
        );
        bytes.push(b'\n');
        std::fs::write(&log_path, bytes).unwrap();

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
        assert_eq!(rep["summary"]["requests"], 2, "both distinct ID-less rows must survive");
        assert_eq!(rep["summary"]["prompt_tokens"], 3000);
        let sw_models = rep["by_swarm"][0]["models"].as_array().unwrap();
        assert_eq!(
            sw_models,
            &vec![Value::from("model,a")],
            "comma in model name must not be split"
        );
        store.shutdown();
    }

    #[test]
    fn legacy_spool_file_recovered_once_on_open() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("stats.db");
        let m0 = 1_800_000_000i64;
        let mut spool_os = OsString::from(db_path.as_os_str());
        spool_os.push(".spool.jsonl");
        let spool_path = PathBuf::from(spool_os);
        std::fs::write(
            &spool_path,
            format!(
                r#"{{"kind":"power","minute_ts":{m0},"node":"studio1","watts_ws":36000.0,"measured_s":60.0,"active_wh":10.0,"idle_wh":0.0,"total_wh":10.0}}"#
            ) + "\n",
        )
        .unwrap();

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
        assert!((rep["summary"]["cluster_total_wh"].as_f64().unwrap() - 10.0).abs() < 1e-6);
        assert!(!spool_path.exists());
        store.shutdown();
    }

    #[test]
    fn legacy_spool_skips_already_applied_spools_and_preserves_request_fields() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("stats.db");
        let m0 = 1_800_000_000i64;
        let mut spool_os = OsString::from(db_path.as_os_str());
        spool_os.push(".spool.jsonl");
        let spool_path = PathBuf::from(spool_os);
        let mut rep_os = OsString::from(spool_path.as_os_str());
        rep_os.push(".replaying");
        let replaying_path = PathBuf::from(rep_os);

        // 1. Pre-create DB with old `applied_spools` table and an already-committed 10 Wh delta
        let replaying_payload = format!(
            r#"{{"kind":"power","minute_ts":{m0},"node":"studio1","watts_ws":36000.0,"measured_s":60.0,"active_wh":10.0,"idle_wh":0.0,"total_wh":10.0}}"#
        ) + "\n";
        std::fs::write(&replaying_path, &replaying_payload).unwrap();
        let replaying_hash = sha256_file_streaming(&replaying_path).unwrap();

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE applied_spools (batch_id TEXT PRIMARY KEY, applied_at REAL NOT NULL);
                 CREATE TABLE power_minutes (minute_ts INTEGER NOT NULL, node TEXT NOT NULL, watts_sum REAL NOT NULL, measured_s REAL NOT NULL, active_wh REAL NOT NULL, idle_wh REAL NOT NULL, total_wh REAL NOT NULL, PRIMARY KEY (minute_ts, node));",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO applied_spools (batch_id, applied_at) VALUES (?1, 1.0)",
                params![replaying_hash],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO power_minutes (minute_ts, node, watts_sum, measured_s, active_wh, idle_wh, total_wh) VALUES (?1, 'studio1', 36000.0, 60.0, 10.0, 0.0, 10.0)",
                params![m0],
            )
            .unwrap();
        }

        // 2. Also write a .spool.jsonl with a persisted failed /v1/messages RequestStatsRow
        std::fs::write(
            &spool_path,
            concat!(
                r#"{"kind":"request","id":"sp-err-1","ts_start":1800000010.0,"ts_end":1800000012.0,"method":"POST","path":"/v1/messages","model":"claude-x","swarm":"sw1","member":"m1","session_id":null,"sticky_key":"sk-1","ua":"omp","group_name":"T4","mode":"tp4","status":500,"is_error":true,"prompt_tokens":1700,"cached_tokens":500,"completion_tokens":40,"bytes_in":100,"bytes_out":200,"active_wh":0.05,"prompt_tokens_incomplete":false,"from_backfill":false}"#,
                "\n"
            ),
        )
        .unwrap();

        let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
        let rep = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::H1,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: Some("sk-1".to_string()),
                now: m0 as f64 + 65.0,
            })
            .unwrap();
        // Power must stay 10.0 Wh (NOT 20.0 Wh!)
        assert!((rep["summary"]["cluster_total_wh"].as_f64().unwrap() - 10.0).abs() < 1e-6);
        // Request must keep is_error=true, sticky_key='sk-1', normalized prompt_tokens=1700 (NOT 2200!)
        assert_eq!(rep["summary"]["requests"], 1);
        assert_eq!(rep["summary"]["errors"], 1);
        assert_eq!(rep["summary"]["prompt_tokens"], 1700);
        assert!(!replaying_path.exists());
        assert!(!spool_path.exists());
        store.shutdown();
    }

    #[test]
    fn discard_request_attempt_settles_concurrent_peer_before_clearing_refused_request() {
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
        store.begin_request("r1", vec!["studio1".to_string()], t0);
        store.begin_request("r2", vec!["studio1".to_string()], t0);
        // r1 is refused at t0 + 0.5 -> r2 gets 50% of [t0, t0+0.5] (0.025 Wh), r1 resets to 0
        store.discard_request_attempt("r1", t0 + 0.5);
        // r2 runs solo on [t0 + 0.5, t0 + 1.0] (0.05 Wh) -> total 0.075 Wh (NOT 0.10 Wh!)
        let wh2 = store.finish_request_energy("r2", t0 + 1.0).unwrap();
        let wh1 = store.finish_request_energy("r1", t0 + 1.0);
        assert!(wh1.is_none(), "discarded r1 must carry zero energy, got {wh1:?}");
        assert!(
            (wh2 - 0.075).abs() < 1e-6,
            "concurrent r2 must receive 0.025 + 0.05 = 0.075 Wh, got {wh2}"
        );
        store.shutdown();
    }

    #[test]
    fn returning_node_does_not_charge_unsampled_earlier_activity_to_idle_returning_tick() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let m0 = 1_800_000_000.0;
        // t=1: A@100W idle
        store.record_power_tick(
            m0 + 1.0,
            &[NodePowerSample {
                node: "A".to_string(),
                watts: 100.0,
                active: false,
            }],
        );
        // t=1.5..2.5: routed activity on A while A is ABSENT from samples (only B sampled at t=2, 3)
        store.begin_request("r-absent", vec!["A".to_string()], m0 + 1.5);
        store.record_power_tick(
            m0 + 2.0,
            &[NodePowerSample {
                node: "B".to_string(),
                watts: 100.0,
                active: false,
            }],
        );
        let _ = store.finish_request_energy("r-absent", m0 + 2.5);
        store.record_power_tick(
            m0 + 3.0,
            &[NodePowerSample {
                node: "B".to_string(),
                watts: 100.0,
                active: false,
            }],
        );
        // t=4.0: A returns IDLE during [3.0, 4.0] -> must report 0 active Wh (NOT stale [1.5, 2.5] activity!)
        store.record_power_tick(
            m0 + 4.0,
            &[
                NodePowerSample {
                    node: "A".to_string(),
                    watts: 100.0,
                    active: false,
                },
                NodePowerSample {
                    node: "B".to_string(),
                    watts: 100.0,
                    active: false,
                },
            ],
        );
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
        assert!(
            rep["summary"]["cluster_active_wh"].as_f64().unwrap().abs() < 1e-6,
            "returning idle node must not charge earlier unsampled activity, got {:?}",
            rep["summary"]["cluster_active_wh"]
        );
        store.shutdown();
    }

    #[test]
    fn identical_idless_lines_across_current_and_rotated_logs_do_not_collide_and_v1_ids_migrate_cleanly() {
        let dir = TempDir::new().unwrap();
        let log_cur = dir.path().join("req.jsonl");
        let log_rot = dir.path().join("req.jsonl.1");
        let db_path = dir.path().join("stats.db");
        let line = concat!(
            r#"{"ts_start":1794593907.0,"ts_end":1794593908.0,"model":"ds4.1","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/chat/completions","key":"k1","prompt_tokens":1000,"cached_tokens":800,"completion_tokens":50}"#,
            "\n"
        );

        // Pre-seed DB with the old v1 16-hex ID for that exact line (simulating upgrade)
        let old_id = legacy_v1_id(
            1_794_593_907.0,
            1_794_593_908.0,
            "/v1/chat/completions",
            100,
            200,
            Some("k1"),
        );
        {
            let conn = open_and_init_db(Some(&db_path)).unwrap();
            conn.execute(
                "INSERT INTO requests (id, ts_start, ts_end, method, path, model, status, is_error, prompt_tokens, cached_tokens, completion_tokens, bytes_in, bytes_out, active_wh, prompt_tokens_incomplete, provenance)
                 VALUES (?1, 1794593907.0, 1794593908.0, 'POST', '/v1/chat/completions', 'ds4.1', 200, 0, 1000, 800, 50, 100, 200, 0.07, 0, 'backfill')",
                params![old_id],
            )
            .unwrap();
        }

        // Put byte-for-byte identical ID-less lines at line 1 of BOTH req.jsonl.1 and req.jsonl
        std::fs::write(&log_rot, line).unwrap();
        std::fs::write(&log_cur, line).unwrap();

        let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
        store.schedule_backfill(&log_cur);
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
        // Old v1 row migrated into req.jsonl.1's new ID (preserving active_wh=0.07), AND req.jsonl's
        // distinct inode gives a second distinct ID -> total 2 rows (NOT 1 collided, NOT 3 duplicated!)
        assert_eq!(rep["summary"]["requests"], 2);
        assert_eq!(rep["summary"]["prompt_tokens"], 2000);
        assert!((rep["summary"]["attributed_active_wh"].as_f64().unwrap() - 0.07).abs() < 1e-6);
        store.shutdown();
    }
}
