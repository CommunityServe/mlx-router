//! Persistent SQLite stats store for trailing 5m..365d/lifetime token, cache, latency,
//! model, swarm/session, and electricity (Wh/kWh) analytics.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsString;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension, ToSql};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::types::unix_now_s;
use crate::util::{emit_structured_log, lock_unpoisoned};

const POWER_MAX_TICK_DT_S: f64 = 5.0;
const POWER_LAST_WATTS_FRESH_S: f64 = 15.0;
const POWER_10S_RETENTION_S: i64 = 1800;
const DB_CHANNEL_CAP: usize = 2048;
const MAX_TX_BATCH_MSGS: usize = 64;
const MAX_BACKFILL_LINE_BYTES: usize = 256 * 1024;
const MAX_SWARM_MEMBERS_PER_ROW: usize = 50;
const MAX_SWARM_MODELS_PER_ROW: usize = 50;

macro_rules! token_buckets_sql {
    () => {
        "COALESCE(SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MIN(cached_tokens, prompt_tokens) ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MAX(prompt_tokens - cached_tokens, 0) ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN prompt_tokens IS NOT NULL AND (cached_tokens IS NULL OR prompt_tokens_incomplete != 0) THEN prompt_tokens ELSE 0 END), 0)"
    };
}

/// Shared SQL expression for `(cached_tokens, uncached_tokens, unknown_cache_tokens)` across
/// summary, time-series, and every breakdown query so incomplete rows never drift out of sync.
const TOKEN_BUCKETS_SQL: &str = token_buckets_sql!();

/// The 12 aggregate columns read by `read_core_agg`: requests, errors, prompt tokens, the three
/// cache buckets, known-cache prompt tokens (hit-rate denominator), completion tokens, decode
/// tokens/seconds, attributed Wh and the count of rows carrying Wh.
const CORE_AGG_SQL: &str = concat!(
    "COUNT(*),
    SUM(CASE WHEN is_error != 0 THEN 1 ELSE 0 END),
    SUM(COALESCE(prompt_tokens, 0)),
    ",
    token_buckets_sql!(),
    ",
    COALESCE(SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN prompt_tokens ELSE 0 END), 0),
    SUM(COALESCE(completion_tokens, 0)),
    SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN completion_tokens ELSE 0 END),
    SUM(CASE WHEN completion_tokens > 0 AND ttft_ms IS NOT NULL AND dur_ms IS NOT NULL AND dur_ms > ttft_ms THEN (dur_ms - ttft_ms) / 1000.0 ELSE 0.0 END),
    SUM(COALESCE(active_wh, 0.0)),
    SUM(CASE WHEN active_wh IS NOT NULL THEN 1 ELSE 0 END)"
);

const TOP_TOKENS_ORDER_SQL: &str =
    "(SUM(COALESCE(prompt_tokens, 0)) + SUM(COALESCE(completion_tokens, 0))) DESC";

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
    const ALL: [Self; 10] = [
        Self::M5,
        Self::M15,
        Self::H1,
        Self::H8,
        Self::D1,
        Self::D7,
        Self::D30,
        Self::D90,
        Self::D365,
        Self::Lifetime,
    ];

    pub fn parse(raw: &str) -> Option<Self> {
        let key = raw.trim().to_ascii_lowercase();
        let key = if key == "all" {
            "lifetime"
        } else {
            key.as_str()
        };
        Self::ALL.into_iter().find(|w| w.as_str() == key)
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

    /// `(duration_s, bucket_s)` of a trailing window; `Lifetime` has neither.
    fn trailing(self) -> Option<(f64, i64)> {
        match self {
            Self::M5 => Some((300.0, 10)),
            Self::M15 => Some((900.0, 30)),
            Self::H1 => Some((3600.0, 60)),
            Self::H8 => Some((28_800.0, 600)),
            Self::D1 => Some((86_400.0, 1800)),
            Self::D7 => Some((604_800.0, 7200)),
            Self::D30 => Some((2_592_000.0, 43_200)),
            Self::D90 => Some((7_776_000.0, 86_400)),
            Self::D365 => Some((31_536_000.0, 604_800)),
            Self::Lifetime => None,
        }
    }

    pub fn duration_s(self) -> Option<f64> {
        self.trailing().map(|(duration, _)| duration)
    }

    /// Series bucket width; `Lifetime` derives it from the span.
    pub fn bucket_s(self, span_s: f64) -> i64 {
        if let Some((_, bucket)) = self.trailing() {
            return bucket;
        }
        [
            (2.0, 3600),
            (14.0, 21_600),
            (120.0, 86_400),
            (730.0, 604_800),
        ]
        .into_iter()
        .find(|&(days, _)| span_s <= days * 86_400.0)
        .map_or(2_592_000, |(_, bucket)| bucket)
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
    pub api_key_id: Option<String>,
    /// True when forced server-side for a non-su client key (scopes coverage, filter options,
    /// and hides cluster-wide power & other keys' breakdowns).
    pub scoped_to_key: bool,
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
    pub api_key_id: Option<String>,
    pub client: Option<String>,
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

#[derive(Debug, Clone, Default)]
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

#[derive(Debug, Clone, Default)]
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
    /// `None` until a fresh watts reading has been attributed.
    energy_wh: Option<f64>,
}

#[derive(Debug, Clone, Copy)]
struct WattsReading {
    ts: f64,
    watts: f64,
}

#[derive(Debug, Clone, Copy)]
struct Interval {
    start: f64,
    end: f64,
}

#[derive(Debug, Default)]
struct NodePowerState {
    last_attr_ts: Option<f64>,
    last_watts: Option<WattsReading>,
    /// Disjoint monotonic routed-activity intervals. Exact interval intersection prevents
    /// stale activity from unsampled gaps from leaking into returning ticks or across
    /// minute/10s boundaries.
    active_intervals: Vec<Interval>,
}

#[derive(Debug, Default)]
struct LivePowerState {
    last_cluster_tick_ts: Option<f64>,
    nodes: HashMap<String, NodePowerState>,
    inflight: HashMap<String, InflightEnergy>,
}

/// Closed set of keys the solver may persist in the stats `meta` table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaKey {
    SolverPosteriorV1,
}

impl MetaKey {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SolverPosteriorV1 => "solver_posterior_v1",
        }
    }
}

/// Largest value `ReadMeta` returns and `upsert_meta_*` accepts.
pub const MAX_META_VALUE_BYTES: usize = 65_536;

type MetaAck = mpsc::SyncSender<Result<u64, ()>>;

/// One queued meta write. `value: None` is an ordered tombstone (`DELETE`).
struct MetaOp {
    key: MetaKey,
    value: Option<String>,
    generation: u64,
    ack: Option<MetaAck>,
}

impl MetaOp {
    fn ack(&self, ok: bool) {
        if let Some(ack) = &self.ack {
            let _ = ack.try_send(if ok { Ok(self.generation) } else { Err(()) });
        }
    }
}

enum DbMsg {
    InsertRequest(Box<RequestStatsRow>),
    UpsertPower(
        Vec<PowerMinuteDelta>,
        Vec<CoverageMinuteDelta>,
        Vec<Power10sDelta>,
    ),
    BackfillJsonl(PathBuf),
    Query(Box<PendingQuery>),
    UpsertMeta(MetaOp),
    ReadMeta {
        key: MetaKey,
        reply: mpsc::SyncSender<Option<String>>,
    },
}

const HISTORY_CACHE_TTL_S: f64 = 3.0;
const HISTORY_CACHE_MAX_ENTRIES: usize = 64;

/// `/stats/history.json` reports keyed by their filters. Lives on the DB actor thread, which
/// clears it before serving anything queued after new request rows, and drops it when the write
/// error count moves. Successful 1 Hz power ticks only age out through the TTL.
#[derive(Default)]
struct HistoryCache {
    reports: HashMap<String, (f64, Value)>,
    write_errors: u64,
}

impl HistoryCache {
    fn key(q: &HistoryQuery) -> String {
        let HistoryQuery {
            window,
            model,
            model_missing,
            swarm,
            member,
            member_missing,
            session,
            api_key_id,
            scoped_to_key,
            now: _,
        } = q;
        format!(
            "{:?}",
            (
                window,
                model,
                model_missing,
                swarm,
                member,
                member_missing,
                session,
                api_key_id,
                scoped_to_key
            )
        )
    }

    fn fresh(computed_at: f64, now: f64) -> bool {
        (0.0..HISTORY_CACHE_TTL_S).contains(&(now - computed_at))
    }

    fn get_or_compute(
        &mut self,
        q: &HistoryQuery,
        write_errors: u64,
        compute: impl FnOnce() -> Result<Value, String>,
    ) -> Result<Value, String> {
        // Every dropped or failed write bumps the count, and reports carry it.
        if self.write_errors != write_errors {
            self.clear();
            self.write_errors = write_errors;
        }
        let key = Self::key(q);
        if let Some((at, report)) = self.reports.get(&key) {
            if Self::fresh(*at, q.now) {
                return Ok(report.clone());
            }
        }
        let report = compute()?;
        self.reports.retain(|_, (at, _)| Self::fresh(*at, q.now));
        if self.reports.len() < HISTORY_CACHE_MAX_ENTRIES {
            self.reports.insert(key, (q.now, report.clone()));
        }
        Ok(report)
    }

    fn clear(&mut self) {
        self.reports.clear();
    }
}

struct PendingQuery {
    query: HistoryQuery,
    electricity_usd_per_kwh: f64,
    reply: mpsc::SyncSender<Result<Value, String>>,
}

/// Losses observed in memory that SQLite has not recorded yet.
#[derive(Debug, Default, Clone, Copy)]
struct UnpersistedGaps {
    requests: u64,
    power_deltas: u64,
    /// Backfill failures seen, and how many of them SQLite has acknowledged. An ack only covers
    /// the failures in its snapshot, so one arriving during a commit stays pending.
    backfill_failures: u64,
    backfill_acked: u64,
    last_gap_ts: u64,
}

impl UnpersistedGaps {
    fn backfill_incomplete(&self) -> bool {
        self.backfill_failures > self.backfill_acked
    }

    fn is_empty(&self) -> bool {
        self.requests == 0 && self.power_deltas == 0 && !self.backfill_incomplete()
    }

    fn stamp(&mut self) {
        self.last_gap_ts = self.last_gap_ts.max(unix_now_s().max(0.0) as u64);
    }
}

#[derive(Debug, Default)]
struct GapTelemetry {
    write_errors: AtomicU64,
    unpersisted: Mutex<UnpersistedGaps>,
    last_write_error: Mutex<Option<String>>,
}

impl GapTelemetry {
    fn record_write_error(&self, err: &str) {
        self.write_errors.fetch_add(1, Ordering::Relaxed);
        *lock_unpoisoned(&self.last_write_error) = Some(err.chars().take(240).collect());
    }

    fn record_backfill_incomplete(&self, err: &str) {
        {
            let mut gaps = lock_unpoisoned(&self.unpersisted);
            gaps.backfill_failures += 1;
            gaps.stamp();
        }
        self.record_write_error(err);
    }

    fn record_dropped_batch(&self, requests: u64, power_deltas: u64, err: &str) {
        if requests > 0 || power_deltas > 0 {
            let mut gaps = lock_unpoisoned(&self.unpersisted);
            gaps.requests += requests;
            gaps.power_deltas += power_deltas;
            gaps.stamp();
        }
        self.record_write_error(err);
    }

    fn snapshot_unpersisted(&self) -> UnpersistedGaps {
        *lock_unpoisoned(&self.unpersisted)
    }

    /// Acknowledge exactly what `snapshot` carried into a committed transaction.
    fn mark_persisted(&self, snapshot: &UnpersistedGaps) {
        let mut gaps = lock_unpoisoned(&self.unpersisted);
        gaps.requests = gaps.requests.saturating_sub(snapshot.requests);
        gaps.power_deltas = gaps.power_deltas.saturating_sub(snapshot.power_deltas);
        gaps.backfill_acked = gaps.backfill_acked.max(snapshot.backfill_failures);
    }

    /// Acknowledge the backfill failures in `snapshot` once every pending path has succeeded.
    fn mark_backfill_recovered(&self, snapshot: &UnpersistedGaps) {
        let mut gaps = lock_unpoisoned(&self.unpersisted);
        gaps.backfill_acked = gaps.backfill_acked.max(snapshot.backfill_failures);
    }

    fn last_error(&self) -> Option<String> {
        lock_unpoisoned(&self.last_write_error).clone()
    }
}

fn queue_err_reason<T>(err: &TrySendError<T>) -> &'static str {
    match err {
        TrySendError::Full(_) => "stats db queue full",
        TrySendError::Disconnected(_) => "stats db worker closed",
    }
}

const SHUTDOWN_JOIN_TIMEOUT: Duration = Duration::from_secs(5);
const BACKFILL_RETRY_INTERVAL: Duration = Duration::from_secs(1);

struct Worker {
    tx: SyncSender<DbMsg>,
    handle: JoinHandle<Result<(), String>>,
    done_rx: mpsc::Receiver<Result<(), String>>,
}

enum WorkerState {
    Running(Worker),
    ShuttingDown(tokio::sync::watch::Receiver<Option<Result<(), String>>>),
    Stopped(Result<(), String>),
}

#[derive(Debug, Clone, Copy)]
enum SendPolicy {
    /// `:memory:` stores apply backpressure so nothing is ever dropped.
    Blocking,
    /// File-backed stores never stall the proxy; drops are counted as gaps.
    DropWhenFull,
}

/// Thread-safe, bounded-memory SQLite WAL stats store backed by a dedicated writer/reader actor.
pub struct StatsStore {
    worker: Mutex<WorkerState>,
    live: Mutex<LivePowerState>,
    electricity_usd_per_kwh: f64,
    telemetry: Arc<GapTelemetry>,
    shutting_down: Arc<AtomicBool>,
    send_policy: SendPolicy,
    db_path: Option<PathBuf>,
}

impl std::fmt::Debug for StatsStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let t = &self.telemetry;
        let gaps = t.snapshot_unpersisted();
        f.debug_struct("StatsStore")
            .field("db_path", &self.db_path)
            .field("electricity_usd_per_kwh", &self.electricity_usd_per_kwh)
            .field("write_errors", &t.write_errors.load(Ordering::Relaxed))
            .field("unpersisted_gap_requests", &gaps.requests)
            .field("unpersisted_gap_power_deltas", &gaps.power_deltas)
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
        let (done_tx, done_rx) = mpsc::sync_channel::<Result<(), String>>(1);
        let handle = thread::Builder::new()
            .name("mlx-router-stats-db".to_string())
            .spawn(move || {
                let res = run_db_actor(conn, rx, tel_c, sd_c);
                let _ = done_tx.try_send(res.clone());
                res
            })
            .map_err(|e| format!("failed spawning stats db thread: {e}"))?;

        let send_policy = match db_path {
            Some(_) => SendPolicy::DropWhenFull,
            None => SendPolicy::Blocking,
        };
        Ok(Arc::new(Self {
            worker: Mutex::new(WorkerState::Running(Worker {
                tx,
                handle,
                done_rx,
            })),
            live: Mutex::new(LivePowerState::default()),
            electricity_usd_per_kwh,
            telemetry,
            shutting_down,
            send_policy,
            db_path,
        }))
    }

    fn send_msg(&self, msg: DbMsg) -> Result<(), TrySendError<DbMsg>> {
        // Clone the SyncSender and release self.worker BEFORE send/try_send so a blocked
        // :memory: producer can never hold the lock and stall shutdown_checked().
        let tx = match &*lock_unpoisoned(&self.worker) {
            WorkerState::Running(worker) => worker.tx.clone(),
            WorkerState::ShuttingDown(_) | WorkerState::Stopped(_) => {
                return Err(TrySendError::Disconnected(msg))
            }
        };
        match self.send_policy {
            SendPolicy::Blocking => tx.send(msg).map_err(|e| TrySendError::Disconnected(e.0)),
            SendPolicy::DropWhenFull => tx.try_send(msg),
        }
    }

    /// Schedule idempotent catch-up backfill from a `request_log` JSONL file (and `.1`).
    pub fn schedule_backfill(&self, jsonl_path: &Path) {
        let _ = self.send_msg(DbMsg::BackfillJsonl(jsonl_path.to_path_buf()));
    }

    /// Snapshot `(unpersisted_gap_requests, unpersisted_gap_power_deltas, write_errors)` for shutdown logging.
    pub fn gap_snapshot(&self) -> (u64, u64, u64) {
        let gaps = self.telemetry.snapshot_unpersisted();
        let write_errors = self.telemetry.write_errors.load(Ordering::Relaxed);
        (gaps.requests, gaps.power_deltas, write_errors)
    }

    /// Attach or update the serving nodes for an active request after connect/handshake succeeds.
    pub fn attach_request_nodes(&self, rid: &str, nodes: Vec<String>, now: f64) {
        if !now.is_finite() {
            return;
        }
        let dedup = dedup_nodes(nodes);
        let mut live = lock_unpoisoned(&self.live);
        settle_rid(&mut live, rid, now);
        settle_nodes(&mut live, &dedup, now);
        if let Some(entry) = live.inflight.get_mut(rid) {
            entry.nodes = dedup;
        } else if !dedup.is_empty() {
            live.inflight.insert(
                rid.to_string(),
                InflightEnergy {
                    nodes: dedup,
                    energy_wh: None,
                },
            );
        }
    }

    /// Detach a rejected or retried upstream attempt: first settle shared nodes up to `now`
    /// so concurrent peers receive their exact split for the shared sub-interval, then drop
    /// `rid` so a subsequent retry starts with a clean slate.
    pub fn discard_request_attempt(&self, rid: &str, now: f64) {
        let mut live = lock_unpoisoned(&self.live);
        settle_rid(&mut live, rid, now);
        live.inflight.remove(rid);
    }

    /// Remove an aborted/unlogged request from in-flight power tracking after settling its nodes.
    pub fn cancel_request(&self, rid: &str) {
        let mut live = lock_unpoisoned(&self.live);
        settle_rid(&mut live, rid, unix_now_s());
        live.inflight.remove(rid);
    }

    /// Finalize an in-flight request, settling all serving nodes at `now` before removing `rid`,
    /// so concurrent peers never double-count the shared sub-interval.
    pub fn finish_request_energy(&self, rid: &str, now: f64) -> Option<f64> {
        let mut live = lock_unpoisoned(&self.live);
        settle_rid(&mut live, rid, now);
        live.inflight.remove(rid)?.energy_wh
    }

    /// Feed a 1 Hz batch of per-node power samples from `DisplayService`.
    /// Each tick is flushed immediately to the bounded SQLite WAL actor (zero 15s volatile buffer).
    pub fn record_power_tick(&self, now: f64, samples: &[NodePowerSample]) {
        if samples.is_empty() || !now.is_finite() {
            return;
        }
        let (power, coverage, power_10s) = {
            let mut live = lock_unpoisoned(&self.live);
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
            let tick_start = now - cluster_dt;

            let mut tick_power: HashMap<(i64, String), PowerMinuteDelta> = HashMap::new();
            let mut tick_coverage: HashMap<i64, f64> = HashMap::new();
            let mut tick_10s: HashMap<i64, Power10sDelta> = HashMap::new();

            // Cluster-level wall-clock coverage across minute and 10-second boundaries.
            for_each_bucket_segment(tick_start, now, 60, |minute_ts, _, _, measured_s| {
                merge_coverage_delta(
                    &mut tick_coverage,
                    CoverageMinuteDelta {
                        minute_ts,
                        measured_s,
                    },
                );
            });
            for_each_bucket_segment(tick_start, now, 10, |bucket_ts, _, _, measured_s| {
                merge_power_10s_delta(
                    &mut tick_10s,
                    Power10sDelta {
                        bucket_ts,
                        measured_s,
                        ..Default::default()
                    },
                );
            });

            for sample in valid_samples {
                // Settle active request attribution up to `now` using this tick's watts.
                settle_node_attribution(&mut live, &sample.node, now, Some(sample.watts));
                let state = live.nodes.entry(sample.node.clone()).or_default();
                // Update last_watts only monotonically (never replace newer reading with older).
                if state.last_watts.is_none_or(|reading| now >= reading.ts) {
                    state.last_watts = Some(WattsReading {
                        ts: now,
                        watts: sample.watts,
                    });
                }

                let intervals = &state.active_intervals;
                let had_routed = interval_overlap_s(intervals, tick_start, now) > 0.0;
                let split = |seg_start: f64, seg_end: f64, seg_dt: f64| {
                    let active_s = if had_routed {
                        interval_overlap_s(intervals, seg_start, seg_end).min(seg_dt)
                    } else if sample.active {
                        seg_dt
                    } else {
                        0.0
                    };
                    let total_wh = sample.watts * seg_dt / 3600.0;
                    let active_wh = sample.watts * active_s / 3600.0;
                    (total_wh, active_wh, (total_wh - active_wh).max(0.0))
                };

                for_each_bucket_segment(tick_start, now, 60, |minute_ts, s, e, seg_dt| {
                    let (total_wh, active_wh, idle_wh) = split(s, e, seg_dt);
                    merge_power_delta(
                        &mut tick_power,
                        PowerMinuteDelta {
                            minute_ts,
                            node: sample.node.clone(),
                            watts_ws: sample.watts * seg_dt,
                            measured_s: seg_dt,
                            active_wh,
                            idle_wh,
                            total_wh,
                        },
                    );
                });
                // Exact 10-second buckets for 5m / 15m charts without expanding minutes.
                for_each_bucket_segment(tick_start, now, 10, |bucket_ts, s, e, seg_dt| {
                    let (_, active_wh, idle_wh) = split(s, e, seg_dt);
                    merge_power_10s_delta(
                        &mut tick_10s,
                        Power10sDelta {
                            bucket_ts,
                            watts_ws: sample.watts * seg_dt,
                            active_wh,
                            idle_wh,
                            ..Default::default()
                        },
                    );
                });

                state.active_intervals.retain(|interval| interval.end > now);
            }

            // Prune stale intervals on absent nodes older than the current tick window so
            // returning nodes never charge earlier unsampled activity into a later interval.
            for state in live.nodes.values_mut() {
                state.active_intervals.retain(|interval| interval.end > tick_start);
            }

            (
                tick_power.into_values().collect::<Vec<_>>(),
                coverage_deltas(tick_coverage),
                tick_10s.into_values().collect::<Vec<_>>(),
            )
        };

        if !power.is_empty() || !coverage.is_empty() || !power_10s.is_empty() {
            let delta_count = power.len() as u64;
            if let Err(err) = self.send_msg(DbMsg::UpsertPower(power, coverage, power_10s)) {
                // Never perform blocking stderr I/O on the caller hot path; only count it.
                self.telemetry
                    .record_dropped_batch(0, delta_count, queue_err_reason(&err));
            }
        }
    }

    /// Enqueue a finished request row without blocking the proxy hot path.
    pub fn record_request(&self, row: RequestStatsRow) {
        if let Err(err) = self.send_msg(DbMsg::InsertRequest(Box::new(row))) {
            // Never perform blocking stderr I/O on the Tokio proxy hot path; only count it.
            self.telemetry
                .record_dropped_batch(1, 0, queue_err_reason(&err));
        }
    }

    /// Read `key` after every earlier queued write has committed. `None` when the key is unset,
    /// its stored value exceeds [`MAX_META_VALUE_BYTES`], or the store is shutting down.
    pub fn read_meta_blocking(&self, key: MetaKey) -> Option<String> {
        if self.shutting_down.load(Ordering::Acquire) {
            return None;
        }
        let tx = self.running_tx()?;
        let (reply, reply_rx) = mpsc::sync_channel(1);
        let mut msg = DbMsg::ReadMeta { key, reply };
        let deadline = std::time::Instant::now() + SHUTDOWN_JOIN_TIMEOUT;
        loop {
            match tx.try_send(msg) {
                Ok(()) => break,
                Err(TrySendError::Disconnected(_)) => return None,
                Err(TrySendError::Full(m)) => {
                    if std::time::Instant::now() >= deadline
                        || self.shutting_down.load(Ordering::Acquire)
                    {
                        return None;
                    }
                    msg = m;
                    thread::sleep(Duration::from_millis(5));
                }
            }
        }
        drop(tx);
        reply_rx.recv().ok().flatten()
    }

    /// Queue a meta upsert (`Some`) or tombstone (`None`) without ever blocking. Returns `false`
    /// when it was not queued (full, closed, shutting down, oversized) so the caller keeps its
    /// dirty flag. `ack` later receives `Ok(generation)` after the SQLite commit, or `Err(())`.
    pub fn upsert_meta_try(
        &self,
        key: MetaKey,
        value: Option<String>,
        generation: u64,
        ack: Option<MetaAck>,
    ) -> bool {
        if self.shutting_down.load(Ordering::Acquire)
            || value.as_ref().is_some_and(|v| v.len() > MAX_META_VALUE_BYTES)
        {
            return false;
        }
        let Some(tx) = self.running_tx() else {
            return false;
        };
        tx.try_send(DbMsg::UpsertMeta(MetaOp {
            key,
            value,
            generation,
            ack,
        }))
        .is_ok()
    }

    /// Queue a meta upsert or tombstone and wait for its commit (shutdown flush; call before
    /// `shutdown_checked`). `Ok(generation)` once committed, `Err(())` otherwise.
    #[allow(clippy::result_unit_err)]
    pub fn upsert_meta_blocking(
        &self,
        key: MetaKey,
        value: Option<String>,
        generation: u64,
    ) -> Result<u64, ()> {
        if self.shutting_down.load(Ordering::Acquire)
            || value.as_ref().is_some_and(|v| v.len() > MAX_META_VALUE_BYTES)
        {
            return Err(());
        }
        let tx = self.running_tx().ok_or(())?;
        let (ack, ack_rx) = mpsc::sync_channel(1);
        let mut msg = DbMsg::UpsertMeta(MetaOp {
            key,
            value,
            generation,
            ack: Some(ack),
        });
        let deadline = std::time::Instant::now() + SHUTDOWN_JOIN_TIMEOUT;
        loop {
            match tx.try_send(msg) {
                Ok(()) => break,
                Err(TrySendError::Disconnected(_)) => return Err(()),
                Err(TrySendError::Full(m)) => {
                    if std::time::Instant::now() >= deadline
                        || self.shutting_down.load(Ordering::Acquire)
                    {
                        return Err(());
                    }
                    msg = m;
                    thread::sleep(Duration::from_millis(5));
                }
            }
        }
        drop(tx);
        ack_rx
            .recv_timeout(SHUTDOWN_JOIN_TIMEOUT)
            .unwrap_or(Err(()))
    }

    /// Clone of the actor sender, taken and released under the worker lock so callers never
    /// hold it across a send.
    fn running_tx(&self) -> Option<SyncSender<DbMsg>> {
        match &*lock_unpoisoned(&self.worker) {
            WorkerState::Running(worker) => Some(worker.tx.clone()),
            WorkerState::ShuttingDown(_) | WorkerState::Stopped(_) => None,
        }
    }

    /// Query historical stats synchronously (intended to be called inside `spawn_blocking`).
    pub fn query_history_blocking(&self, query: HistoryQuery) -> Result<Value, String> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.send_msg(DbMsg::Query(Box::new(PendingQuery {
            query,
            electricity_usd_per_kwh: self.electricity_usd_per_kwh,
            reply: reply_tx,
        })))
        .map_err(|err| match err {
            TrySendError::Full(_) => "stats db queue is temporarily busy".to_string(),
            TrySendError::Disconnected(_) => "stats db worker closed".to_string(),
        })?;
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

    /// Signal bounded shutdown, close the channel, and join the DB worker with a deadline,
    /// returning an error if SQLite could not commit remaining queued writes or gap metadata.
    pub fn shutdown_checked(&self) -> Result<(), String> {
        self.shutdown_checked_with_timeout(SHUTDOWN_JOIN_TIMEOUT)
    }

    fn shutdown_checked_with_timeout(&self, timeout: Duration) -> Result<(), String> {
        self.shutting_down.store(true, Ordering::Release);
        let (tx, handle, done_rx, done_tx) = {
            let mut w = lock_unpoisoned(&self.worker);
            match std::mem::replace(&mut *w, WorkerState::Stopped(Ok(()))) {
                WorkerState::Running(Worker {
                    tx,
                    handle,
                    done_rx,
                }) => {
                    let (done_tx, done_rx_shared) = tokio::sync::watch::channel(None);
                    *w = WorkerState::ShuttingDown(done_rx_shared);
                    (tx, handle, done_rx, done_tx)
                }
                WorkerState::ShuttingDown(rx) => {
                    *w = WorkerState::ShuttingDown(rx.clone());
                    drop(w);
                    let deadline = std::time::Instant::now() + timeout;
                    loop {
                        if let Some(res) = rx.borrow().clone() {
                            return res;
                        }
                        if std::time::Instant::now() >= deadline {
                            return Err(format!(
                                "stats db worker shutdown timed out after {:?}",
                                timeout
                            ));
                        }
                        std::thread::sleep(Duration::from_millis(5));
                        let _ = rx.has_changed();
                    }
                }
                WorkerState::Stopped(res) => {
                    *w = WorkerState::Stopped(res.clone());
                    return res;
                }
            }
        };
        // Closing the sender signals EOF after queued writes drain, so join can never deadlock.
        drop(tx);
        let res = match done_rx.recv_timeout(timeout) {
            Ok(res) => {
                let _ = handle.join();
                res
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let msg = format!(
                    "stats db worker shutdown timed out after {:?} (detached)",
                    timeout
                );
                self.telemetry.record_backfill_incomplete(&msg);
                emit_structured_log(&json!({
                    "event": "stats_db_shutdown_timeout",
                    "error": msg,
                }));
                Err(msg)
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => handle
                .join()
                .unwrap_or_else(|_| Err("stats db worker thread panicked".to_string())),
        };
        *lock_unpoisoned(&self.worker) = WorkerState::Stopped(res.clone());
        let _ = done_tx.send(Some(res.clone()));
        res
    }

    /// Close the channel and join the DB worker cleanly, logging any terminal flush failure.
    pub fn shutdown(&self) {
        if let Err(err) = self.shutdown_checked() {
            let gaps = self.telemetry.snapshot_unpersisted();
            emit_structured_log(&json!({
                "event": "stats_db_shutdown_error",
                "error": err,
                "unpersisted_gap_requests": gaps.requests,
                "unpersisted_gap_power_deltas": gaps.power_deltas,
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
    let state = live.nodes.entry(node.to_string()).or_default();
    // Advance last_attr_ts strictly monotonically so an earlier ts_end passed to
    // finish_request_energy after a 1 Hz power tick never moves settlement backwards.
    if state.last_attr_ts.is_some_and(|prev| now <= prev) {
        return;
    }
    let Some(prev_ts) = state.last_attr_ts.replace(now) else {
        return;
    };
    let dt = (now - prev_ts).clamp(0.0, POWER_MAX_TICK_DT_S);
    if dt <= 0.0 {
        return;
    }
    let serves = |infl: &InflightEnergy| infl.nodes.iter().any(|n| n == node);
    let sharers = live.inflight.values().filter(|infl| serves(infl)).count();
    if sharers == 0 {
        return;
    }
    // Record the exact monotonic routed-activity interval `(now - dt, now)` for exact
    // tick/minute/10s intersection (keeping at most recent intervals within POWER_MAX_TICK_DT_S).
    let keep_after = now - POWER_MAX_TICK_DT_S - 1.0;
    state.active_intervals.retain(|interval| interval.end > keep_after);
    state.active_intervals.push(Interval {
        start: now - dt,
        end: now,
    });
    let fresh_reading = state
        .last_watts
        .filter(|reading| (now - reading.ts) <= POWER_LAST_WATTS_FRESH_S)
        .map(|reading| reading.watts);
    let Some(watts) = watts_override
        .filter(|w| w.is_finite() && *w >= 0.0)
        .or(fresh_reading.filter(|w| w.is_finite() && *w >= 0.0))
    else {
        return;
    };
    let share_wh = (watts * dt / 3600.0) / (sharers as f64);
    for infl in live.inflight.values_mut().filter(|infl| serves(infl)) {
        *infl.energy_wh.get_or_insert(0.0) += share_wh;
    }
}

fn settle_nodes(live: &mut LivePowerState, nodes: &[String], now: f64) {
    if now.is_finite() {
        for node in nodes {
            settle_node_attribution(live, node, now, None);
        }
    }
}

fn settle_rid(live: &mut LivePowerState, rid: &str, now: f64) {
    let nodes = live
        .inflight
        .get(rid)
        .map(|e| e.nodes.clone())
        .unwrap_or_default();
    settle_nodes(live, &nodes, now);
}

/// Split `[start, end)` at multiples of `width_s`, calling `f(bucket_ts, seg_start, seg_end, seg_dt)` per piece.
fn for_each_bucket_segment(
    start: f64,
    end: f64,
    width_s: i64,
    mut f: impl FnMut(i64, f64, f64, f64),
) {
    let mut seg_start = start;
    while seg_start < end - 1e-9 {
        let bucket_ts = (seg_start.floor() as i64).div_euclid(width_s) * width_s;
        let seg_end = end.min((bucket_ts + width_s) as f64);
        let seg_dt = (seg_end - seg_start).max(0.0);
        if seg_dt <= 0.0 {
            break;
        }
        f(bucket_ts, seg_start, seg_end, seg_dt);
        seg_start = seg_end;
    }
}

fn coverage_deltas(map: HashMap<i64, f64>) -> Vec<CoverageMinuteDelta> {
    map.into_iter()
        .map(|(minute_ts, measured_s)| CoverageMinuteDelta {
            minute_ts,
            measured_s,
        })
        .collect()
}

fn interval_overlap_s(intervals: &[Interval], start: f64, end: f64) -> f64 {
    if end <= start || intervals.is_empty() {
        return 0.0;
    }
    let mut total = 0.0;
    for interval in intervals {
        let ov = interval.end.min(end) - interval.start.max(start);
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
             api_key_id TEXT,
             client TEXT,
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
    let mode_of = |verb: &str| {
        file.metadata()
            .map(|m| m.permissions().mode())
            .map_err(|e| format!("failed {verb} stats file {}: {e}", path.display()))
    };
    let mode = mode_of("stating")?;
    if mode & 0o077 != 0 {
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(|e| {
                format!(
                    "refusing permissive stats file {} (mode {:o}): {e}",
                    path.display(),
                    mode & 0o777
                )
            })?;
        let verify_mode = mode_of("re-stating")?;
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

fn migrate_requests_schema(conn: &mut Connection) -> Result<(), String> {
    let cols = query_vec(
        conn,
        "PRAGMA table_info(requests)",
        &[],
        "table_info",
        |row| row.get::<_, String>(1),
    )?;
    let has_col = |name: &str| cols.iter().any(|c| c == name);
    let prov_migrated = read_meta(conn, "schema_provenance_migrated")?;

    let mut steps: Vec<(&str, &str)> = Vec::new();
    if !has_col("prompt_tokens_incomplete") {
        steps.push((
            "ALTER TABLE requests ADD COLUMN prompt_tokens_incomplete INTEGER NOT NULL DEFAULT 0",
            "migrate requests.prompt_tokens_incomplete error",
        ));
    }
    if !has_col("provenance") {
        steps.push((
            "ALTER TABLE requests ADD COLUMN provenance TEXT NOT NULL DEFAULT 'unknown'",
            "migrate requests.provenance error",
        ));
    }
    if !has_col("api_key_id") {
        steps.push((
            "ALTER TABLE requests ADD COLUMN api_key_id TEXT",
            "migrate requests.api_key_id error",
        ));
    }
    if !has_col("client") {
        steps.push((
            "ALTER TABLE requests ADD COLUMN client TEXT",
            "migrate requests.client error",
        ));
    }
    if has_col("from_backfill") && prov_migrated.as_deref() != Some("1") {
        steps.push((
            "UPDATE requests SET provenance = 'backfill' WHERE from_backfill != 0 AND provenance = 'unknown'",
            "migrate requests.from_backfill -> provenance error",
        ));
        steps.push((
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('schema_provenance_migrated', '1')",
            "migrate schema_provenance_migrated marker error",
        ));
    }
    if !steps.is_empty() {
        // Wrap DDL + backfill migration + completion marker in ONE atomic SQLite transaction
        // so an interrupted migration always resumes cleanly on next startup.
        let tx = conn
            .transaction()
            .map_err(|e| format!("schema migration begin tx error: {e}"))?;
        for (sql, label) in steps {
            tx.execute(sql, []).map_err(|e| format!("{label}: {e}"))?;
        }
        tx.commit()
            .map_err(|e| format!("schema migration commit error: {e}"))?;
    }
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_requests_api_key_ts ON requests(api_key_id, ts_end)",
        [],
    )
    .map_err(|e| format!("create idx_requests_api_key_ts error: {e}"))?;
    Ok(())
}

fn merge_power_10s_delta(pending: &mut HashMap<i64, Power10sDelta>, b: Power10sDelta) {
    let entry = pending.entry(b.bucket_ts).or_insert_with(|| Power10sDelta {
        bucket_ts: b.bucket_ts,
        ..Default::default()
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
    let entry = pending_power
        .entry((p.minute_ts, p.node.clone()))
        .or_insert_with(|| PowerMinuteDelta {
            minute_ts: p.minute_ts,
            node: p.node,
            ..Default::default()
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

/// `value` for `key`, or `None` when unset or longer than `MAX_META_VALUE_BYTES`; the size check
/// runs in SQLite so an oversized value never reaches Rust memory.
fn read_meta_bounded(conn: &Connection, key: MetaKey) -> Option<String> {
    conn.query_row(
        "SELECT CASE WHEN LENGTH(CAST(value AS BLOB)) <= ?2 THEN value ELSE NULL END \
         FROM meta WHERE key = ?1",
        params![key.as_str(), MAX_META_VALUE_BYTES as i64],
        |r| r.get::<_, Option<String>>(0),
    )
    .optional()
    .ok()
    .flatten()
    .flatten()
}

/// Apply queued meta ops inside `tx`. Only the last op per key matters, so earlier ones are
/// skipped and a later tombstone is never overwritten by an earlier upsert.
fn write_meta_ops_tx(tx: &rusqlite::Transaction<'_>, ops: &[MetaOp]) -> rusqlite::Result<()> {
    for (i, op) in ops.iter().enumerate() {
        if ops[i + 1..].iter().any(|later| later.key == op.key) {
            continue;
        }
        match &op.value {
            Some(v) => tx.execute(
                "INSERT INTO meta (key, value) VALUES (?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![op.key.as_str(), v],
            )?,
            None => tx.execute(
                "DELETE FROM meta WHERE key = ?1",
                params![op.key.as_str()],
            )?,
        };
    }
    Ok(())
}

fn read_meta(conn: &Connection, key: &str) -> Result<Option<String>, String> {
    query_one(
        conn,
        "SELECT value FROM meta WHERE key = ?1",
        params![key],
        |r| r.get(0),
    )
    .optional()
    .map_err(|e| format!("meta read {key} error: {e}"))
}

fn read_meta_u64(conn: &Connection, key: &str) -> Result<u64, String> {
    Ok(read_meta(conn, key)?
        .and_then(|s| s.parse().ok())
        .unwrap_or(0))
}

fn write_gap_meta_tx(
    tx: &rusqlite::Transaction<'_>,
    add_reqs: u64,
    add_pwr: u64,
    backfill_incomplete: Option<bool>,
    last_gap_ts: u64,
) -> rusqlite::Result<()> {
    for (key, add) in [("gap_requests", add_reqs), ("gap_power_deltas", add_pwr)] {
        if add > 0 {
            tx.execute(
                "INSERT INTO meta (key, value) VALUES (?1, CAST(?2 AS TEXT))
                 ON CONFLICT(key) DO UPDATE SET
                     value = CAST(CAST(meta.value AS INTEGER) + ?2 AS TEXT)",
                params![key, add as i64],
            )?;
        }
    }
    if let Some(inc) = backfill_incomplete {
        tx.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('backfill_incomplete', ?1)",
            params![if inc { "1" } else { "0" }],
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
    let gaps = telemetry.snapshot_unpersisted();
    if gaps.is_empty() {
        return Ok(());
    }
    let tx = conn.transaction()?;
    write_gap_meta_tx(
        &tx,
        gaps.requests,
        gaps.power_deltas,
        gaps.backfill_incomplete().then_some(true),
        gaps.last_gap_ts,
    )?;
    tx.commit()?;
    telemetry.mark_persisted(&gaps);
    Ok(())
}

enum ActorPhase {
    Active,
    /// A write failed during shutdown: stop touching SQLite and tally what is left as gaps.
    DrainingFailed(String),
}

fn run_db_actor(
    mut conn: Connection,
    rx: mpsc::Receiver<DbMsg>,
    telemetry: Arc<GapTelemetry>,
    shutting_down: Arc<AtomicBool>,
) -> Result<(), String> {
    let mut phase = ActorPhase::Active;
    let mut pending_backfill: Vec<PathBuf> = Vec::new();
    let mut logged_gap_reqs: u64 = 0;
    let mut logged_gap_pwr: u64 = 0;
    let mut history_cache = HistoryCache::default();
    let is_shutting_down = || shutting_down.load(Ordering::Acquire);
    let persist_gaps = |conn: &mut Connection| {
        if let Err(err) = persist_unpersisted_gaps(conn, &telemetry) {
            telemetry.record_write_error(&err.to_string());
        }
    };

    loop {
        let needs_retry = !pending_backfill.is_empty()
            || telemetry.snapshot_unpersisted().backfill_incomplete();
        let first_msg = if needs_retry && !is_shutting_down() {
            match rx.recv_timeout(BACKFILL_RETRY_INTERVAL) {
                Ok(m) => Some(m),
                Err(mpsc::RecvTimeoutError::Timeout) => None,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        } else {
            match rx.recv() {
                Ok(m) => Some(m),
                Err(_) => break,
            }
        };
        if is_shutting_down() {
            let _ = conn.busy_timeout(Duration::from_millis(100));
        }

        let mut reqs: Vec<RequestStatsRow> = Vec::new();
        let mut power_map: HashMap<(i64, String), PowerMinuteDelta> = HashMap::new();
        let mut power_delta_count: u64 = 0;
        let mut cov_map: HashMap<i64, f64> = HashMap::new();
        let mut b10_map: HashMap<i64, Power10sDelta> = HashMap::new();
        let mut query_opt: Option<PendingQuery> = None;
        let mut meta_ops: Vec<MetaOp> = Vec::new();
        let mut read_meta_opt: Option<(MetaKey, mpsc::SyncSender<Option<String>>)> = None;
        let mut batch_msgs = 0usize;

        if let Some(mut msg) = first_msg {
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
                    DbMsg::Query(q) => query_opt = Some(*q),
                    DbMsg::UpsertMeta(op) => meta_ops.push(op),
                    DbMsg::ReadMeta { key, reply } => read_meta_opt = Some((key, reply)),
                }
                if query_opt.is_some()
                    || read_meta_opt.is_some()
                    || batch_msgs >= MAX_TX_BATCH_MSGS
                {
                    break;
                }
                match rx.try_recv() {
                    Ok(next) => msg = next,
                    Err(_) => break,
                }
            }
        }

        // Emit structured drop telemetry from the actor thread (never blocking Tokio proxy tasks).
        let observed = telemetry.snapshot_unpersisted();
        if observed.requests > logged_gap_reqs || observed.power_deltas > logged_gap_pwr {
            emit_structured_log(&json!({
                "event": "stats_db_queue_drops_observed",
                "unpersisted_gap_requests": observed.requests,
                "unpersisted_gap_power_deltas": observed.power_deltas,
                "last_error": telemetry.last_error(),
            }));
            logged_gap_reqs = observed.requests;
            logged_gap_pwr = observed.power_deltas;
        }

        // Once a write fails during shutdown, stop blocking on SQLite and tally all remaining
        // queued messages into the gap counters so shutdown finishes promptly.
        if let ActorPhase::DrainingFailed(ref err_msg) = phase {
            if !reqs.is_empty() || power_delta_count > 0 {
                telemetry.record_dropped_batch(reqs.len() as u64, power_delta_count, err_msg);
            }
            for op in &meta_ops {
                op.ack(false);
            }
            if let Some(pq) = query_opt {
                let _ = pq
                    .reply
                    .send(Err(format!("stats db shutting down: {err_msg}")));
            }
            continue;
        }

        if !reqs.is_empty()
            || !power_map.is_empty()
            || !cov_map.is_empty()
            || !b10_map.is_empty()
            || !meta_ops.is_empty()
        {
            let power_slice: Vec<PowerMinuteDelta> = power_map.into_values().collect();
            let cov_slice = coverage_deltas(cov_map);
            let b10_slice: Vec<Power10sDelta> = b10_map.into_values().collect();
            let gaps = telemetry.snapshot_unpersisted();
            match commit_write_batch(
                &mut conn,
                &reqs,
                &power_slice,
                &cov_slice,
                &b10_slice,
                &meta_ops,
                &gaps,
            ) {
                Ok(()) => {
                    for op in &meta_ops {
                        op.ack(true);
                    }
                    telemetry.mark_persisted(&gaps);
                    logged_gap_reqs = logged_gap_reqs.saturating_sub(gaps.requests);
                    logged_gap_pwr = logged_gap_pwr.saturating_sub(gaps.power_deltas);
                }
                Err(err) => {
                    for op in &meta_ops {
                        op.ack(false);
                    }
                    let err_s = err.to_string();
                    telemetry.record_dropped_batch(reqs.len() as u64, power_delta_count, &err_s);
                    emit_structured_log(&json!({
                        "event": "stats_db_write_error",
                        "error": err_s,
                        "dropped_requests": reqs.len(),
                        "dropped_power_deltas": power_delta_count,
                    }));
                    if is_shutting_down() {
                        phase = ActorPhase::DrainingFailed(err_s);
                        continue;
                    }
                }
            }
        }

        if !reqs.is_empty() || !pending_backfill.is_empty() {
            history_cache.clear();
        }

        // Run or retry any pending JSONL backfill paths (interruptible on shutdown).
        if !pending_backfill.is_empty() {
            let mut had_error: Option<String> = None;
            pending_backfill.retain(|path| {
                if is_shutting_down() {
                    let msg = "backfill interrupted by shutdown".to_string();
                    telemetry.record_backfill_incomplete(&msg);
                    had_error = Some(msg);
                    return true;
                }
                match import_jsonl_backfill(&mut conn, path, &shutting_down) {
                    Ok(()) => false,
                    Err(err) => {
                        telemetry.record_backfill_incomplete(&err);
                        emit_structured_log(&json!({
                            "event": "stats_db_backfill_failed",
                            "path": path.to_string_lossy(),
                            "error": err,
                        }));
                        had_error = Some(err);
                        true
                    }
                }
            });
            if let Some(err) = had_error {
                // Best-effort immediate meta commit; if DB is still locked, the failure stays
                // pending and commits on the next recovery tx.
                let _ = persist_unpersisted_gaps(&mut conn, &telemetry);
                if is_shutting_down() && matches!(phase, ActorPhase::Active) {
                    phase = ActorPhase::DrainingFailed(err);
                }
            } else {
                // All pending backfill paths succeeded: clear backfill_incomplete in a checked tx.
                let recovered = telemetry.snapshot_unpersisted();
                match conn.transaction().and_then(|tx| {
                    write_gap_meta_tx(&tx, 0, 0, Some(false), 0)?;
                    tx.commit()
                }) {
                    Ok(()) => telemetry.mark_backfill_recovered(&recovered),
                    Err(err) => telemetry.record_write_error(&err.to_string()),
                }
            }
        }

        // Retry persisting any unpersisted backfill_incomplete marker on idle/tick recovery.
        if pending_backfill.is_empty() && telemetry.snapshot_unpersisted().backfill_incomplete() {
            persist_gaps(&mut conn);
        }

        if let Some(pq) = query_opt {
            // Opportunistically persist any unpersisted gap counters before serving a query
            // so recovered outages survive restarts even when traffic goes idle.
            persist_gaps(&mut conn);
            let write_errors = telemetry.write_errors.load(Ordering::Relaxed);
            let res = history_cache.get_or_compute(&pq.query, write_errors, || {
                execute_history_query(&conn, &pq.query, pq.electricity_usd_per_kwh, &telemetry)
            });
            let _ = pq.reply.send(res);
        }

        if let Some((key, reply)) = read_meta_opt {
            let _ = reply.send(read_meta_bounded(&conn, key));
        }
    }

    if let ActorPhase::DrainingFailed(err) = phase {
        return Err(err);
    }
    let _ = conn.busy_timeout(Duration::from_millis(100));
    let mut failure: Option<String> = None;
    if !pending_backfill.is_empty() {
        let msg = format!(
            "backfill did not complete before shutdown ({} path(s) pending)",
            pending_backfill.len()
        );
        telemetry.record_backfill_incomplete(&msg);
        failure = Some(msg);
    }
    if let Err(err) = persist_unpersisted_gaps(&mut conn, &telemetry) {
        let err_s = err.to_string();
        telemetry.record_write_error(&err_s);
        failure.get_or_insert(err_s);
    }

    failure.map_or(Ok(()), Err)
}

const REQUEST_INSERT_HEAD: &str = "(
    id, ts_start, ts_end, method, path, model, swarm, member, session_id, sticky_key,
    ua, group_name, mode, status, is_error, prompt_tokens, cached_tokens,
    completion_tokens, ttfb_ms, ttft_ms, dur_ms, total_ms, bytes_in, bytes_out,
    active_wh, prompt_tokens_incomplete, api_key_id, client, provenance
) VALUES (
    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17,
    ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ";

/// Rows whose provenance is still `unknown` are upgraded to a backfilled row only when the
/// incoming prompt count is strictly more informative than the stored one.
const UNKNOWN_UPGRADE_SQL: &str = "requests.prompt_tokens IS NULL
    OR requests.prompt_tokens < excluded.prompt_tokens
    OR (requests.prompt_tokens = excluded.prompt_tokens AND requests.active_wh IS NULL AND COALESCE(excluded.cached_tokens, 0) > 0)";

/// Backfill conflict resolution for one prompt-token column: `complete` wins for complete
/// incoming rows, live rows are kept, and backfill/upgradable-unknown rows adopt `adopt`.
fn backfill_merge_case(complete: &str, adopt: &str, keep: &str) -> String {
    format!(
        "CASE
            WHEN excluded.prompt_tokens_incomplete = 0 AND excluded.prompt_tokens IS NOT NULL THEN {complete}
            WHEN requests.provenance = 'live' THEN {keep}
            WHEN requests.provenance = 'backfill' AND excluded.prompt_tokens IS NOT NULL THEN {adopt}
            WHEN requests.provenance = 'unknown' AND excluded.prompt_tokens IS NOT NULL AND (
                {UNKNOWN_UPGRADE_SQL}
            ) THEN {adopt}
            ELSE {keep}
        END"
    )
}

impl RequestStatsRow {
    /// Execute an insert prepared from `REQUEST_INSERT_HEAD`; `bind_provenance` binds `?29`.
    fn execute_insert(
        &self,
        stmt: &mut rusqlite::Statement<'_>,
        bind_provenance: bool,
    ) -> rusqlite::Result<usize> {
        let is_error = i64::from(self.is_error);
        let incomplete = i64::from(self.prompt_tokens_incomplete);
        let (prompt, cached, completion) = (
            self.prompt_tokens.map(|v| v as i64),
            self.cached_tokens.map(|v| v as i64),
            self.completion_tokens.map(|v| v as i64),
        );
        let (bytes_in, bytes_out) = (self.bytes_in as i64, self.bytes_out as i64);
        let provenance = self.provenance.as_str();
        let mut p: Vec<&dyn ToSql> = vec![
            &self.id,
            &self.ts_start,
            &self.ts_end,
            &self.method,
            &self.path,
            &self.model,
            &self.swarm,
            &self.member,
            &self.session_id,
            &self.sticky_key,
            &self.ua,
            &self.group_name,
            &self.mode,
            &self.status,
            &is_error,
            &prompt,
            &cached,
            &completion,
            &self.ttfb_ms,
            &self.ttft_ms,
            &self.dur_ms,
            &self.total_ms,
            &bytes_in,
            &bytes_out,
            &self.active_wh,
            &incomplete,
            &self.api_key_id,
            &self.client,
        ];
        if bind_provenance {
            p.push(&provenance);
        }
        stmt.execute(p.as_slice())
    }
}

fn commit_write_batch(
    conn: &mut Connection,
    reqs: &[RequestStatsRow],
    power: &[PowerMinuteDelta],
    coverage: &[CoverageMinuteDelta],
    power_10s: &[Power10sDelta],
    meta: &[MetaOp],
    gaps: &UnpersistedGaps,
) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    write_batch_in_tx(&tx, reqs, power, coverage, power_10s)?;
    write_meta_ops_tx(&tx, meta)?;
    write_gap_meta_tx(
        &tx,
        gaps.requests,
        gaps.power_deltas,
        gaps.backfill_incomplete().then_some(true),
        gaps.last_gap_ts,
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
        let mut stmt = tx.prepare_cached(&format!(
            "INSERT OR REPLACE INTO requests {REQUEST_INSERT_HEAD}?29)"
        ))?;
        for r in reqs {
            r.execute_insert(&mut stmt, true)?;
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
        let max_bkt = power_10s.iter().fold(0, |m, b| m.max(b.bucket_ts));
        for b in power_10s {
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
            tx.execute(
                "DELETE FROM power_10s WHERE bucket_ts < ?1",
                params![cutoff],
            )?;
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
            return Ok(saw_any.then_some(!oversized));
        }
        saw_any = true;
        let nl_pos = chunk.iter().position(|&b| b == b'\n');
        let end = nl_pos.unwrap_or(chunk.len());
        if !oversized {
            if buf.len().saturating_add(end) <= max_bytes {
                buf.extend_from_slice(&chunk[..end]);
            } else {
                oversized = true;
                buf.clear();
            }
        }
        reader.consume(nl_pos.map_or(end, |p| p + 1));
        if nl_pos.is_some() {
            return Ok(Some(!oversized));
        }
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

fn migrate_legacy_row_id(
    tx: &rusqlite::Transaction<'_>,
    row: &mut RequestStatsRow,
) -> Result<(), String> {
    let old_id = legacy_v1_id(
        row.ts_start,
        row.ts_end,
        &row.path,
        row.bytes_in,
        row.bytes_out,
        row.sticky_key.as_deref(),
    );
    if old_id == row.id {
        return Ok(());
    }
    let moved = tx
        .execute(
            "UPDATE OR IGNORE requests SET id = ?2 WHERE id = ?1",
            params![&old_id, &row.id],
        )
        .map_err(|e| format!("backfill old-id rename error: {e}"))?;
    if moved == 0 {
        if let Ok(Some(old_wh)) = tx
            .query_row(
                "SELECT active_wh FROM requests WHERE id = ?1",
                params![&old_id],
                |r| r.get::<_, Option<f64>>(0),
            )
            .optional()
        {
            row.active_wh = row.active_wh.or(old_wh);
            let _ = tx.execute("DELETE FROM requests WHERE id = ?1", params![&old_id]);
        }
    }
    Ok(())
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
        if read_meta(conn, &sig_key)?.as_deref() == Some(cur_sig.as_str()) {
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
        let mut stmt = tx
            .prepare(&format!(
                "INSERT INTO requests {REQUEST_INSERT_HEAD}'backfill')
                ON CONFLICT(id) DO UPDATE SET
                    model = COALESCE(requests.model, excluded.model),
                    swarm = COALESCE(requests.swarm, excluded.swarm),
                    member = COALESCE(requests.member, excluded.member),
                    session_id = COALESCE(requests.session_id, excluded.session_id),
                    api_key_id = COALESCE(requests.api_key_id, excluded.api_key_id),
                    client = COALESCE(requests.client, excluded.client),
                    prompt_tokens = {},
                    cached_tokens = {},
                    prompt_tokens_incomplete = {},
                    provenance = CASE
                        WHEN requests.provenance = 'live' THEN 'live'
                        WHEN requests.provenance = 'unknown' AND excluded.prompt_tokens IS NOT NULL AND (
                            excluded.prompt_tokens_incomplete = 0 OR {UNKNOWN_UPGRADE_SQL}
                        ) THEN 'backfill'
                        ELSE requests.provenance
                    END,
                    completion_tokens = COALESCE(excluded.completion_tokens, requests.completion_tokens),
                    active_wh = COALESCE(requests.active_wh, excluded.active_wh)",
                backfill_merge_case("excluded.prompt_tokens", "excluded.prompt_tokens", "requests.prompt_tokens"),
                backfill_merge_case(
                    "COALESCE(excluded.cached_tokens, requests.cached_tokens)",
                    "COALESCE(excluded.cached_tokens, requests.cached_tokens)",
                    "requests.cached_tokens",
                ),
                backfill_merge_case("0", "excluded.prompt_tokens_incomplete", "requests.prompt_tokens_incomplete"),
            ))
            .map_err(|e| format!("backfill prepare error: {e}"))?;

        for (src, _, _, file_id) in &to_import {
            let file =
                File::open(src).map_err(|e| format!("open {} failed: {e}", src.display()))?;
            let mut reader = BufReader::new(file);
            let mut line_buf = Vec::new();
            let mut line_no: u64 = 0;
            while let Some(complete) = read_capped_line(
                &mut reader,
                &mut line_buf,
                MAX_BACKFILL_LINE_BYTES,
                Some(shutting_down),
            )
            .map_err(|e| format!("read {} failed: {e}", src.display()))?
            {
                line_no += 1;
                if !complete {
                    skipped_lines += 1;
                    continue;
                }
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
                let Some(mut row) =
                    parse_jsonl_row(&obj, Some((file_id.as_str(), line_no, trimmed)))
                else {
                    continue;
                };
                // Seamless upgrade for ID-less rows previously imported under the v1 16-hex ID:
                // migrate the old row into the new `(file_id, line_no, raw_line)` key so re-import
                // never duplicates previously backfilled ID-less rows.
                if non_empty_opt(obj.get("id").and_then(Value::as_str)).is_none() {
                    migrate_legacy_row_id(&tx, &mut row)?;
                }
                row.execute_insert(&mut stmt, false)
                    .map_err(|e| format!("backfill insert error: {e}"))?;
            }
        }
    }
    if skipped_lines > 0 {
        write_gap_meta_tx(&tx, skipped_lines, 0, None, unix_now_s().max(0.0) as u64)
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

/// How much of a logged request's prompt size is known.
enum PromptTokenCount {
    Missing,
    Exact(u64),
    /// Legacy `/v1/messages` rows that never logged cache-creation tokens.
    AtLeast(u64),
}

impl PromptTokenCount {
    fn of(path: &str, cached: Option<u64>, uint: impl Fn(&str) -> Option<u64>) -> Self {
        if let Some(normalized) = uint("stats_prompt_tokens") {
            return Self::Exact(normalized);
        }
        let raw = uint("prompt_tokens");
        if path != "/v1/messages" {
            return raw.map_or(Self::Missing, Self::Exact);
        }
        let input_and_cached = raw.unwrap_or(0).saturating_add(cached.unwrap_or(0));
        // Legacy `/v1/messages` logs dropped `cache_creation_input_tokens`. Reconstruct the exact
        // total when `cache_creation_tokens` was logged; otherwise keep the lower bound so the
        // summary surfaces incompleteness and excludes it from cache hit rate ratios.
        match uint("cache_creation_tokens") {
            Some(created) => Self::Exact(input_and_cached.saturating_add(created)),
            None if raw.is_some() || cached.is_some() => Self::AtLeast(input_and_cached),
            None => Self::Missing,
        }
    }

    /// The `(prompt_tokens, prompt_tokens_incomplete)` column pair.
    fn columns(self) -> (Option<u64>, bool) {
        match self {
            Self::Missing => (None, false),
            Self::Exact(n) => (Some(n), false),
            Self::AtLeast(n) => (Some(n), true),
        }
    }
}

fn parse_jsonl_row(
    obj: &serde_json::Map<String, Value>,
    source_line: Option<(&str, u64, &str)>,
) -> Option<RequestStatsRow> {
    let text = |k: &str| non_empty_opt(obj.get(k).and_then(Value::as_str));
    let uint = |k: &str| obj.get(k).and_then(Value::as_u64);
    let finite = |k: &str| obj.get(k).and_then(Value::as_f64).filter(|v| v.is_finite());
    let ts_start = obj.get("ts_start")?.as_f64()?;
    let ts_end = obj
        .get("ts_end")
        .and_then(Value::as_f64)
        .unwrap_or(ts_start);
    if !ts_start.is_finite() || !ts_end.is_finite() {
        return None;
    }
    let method = obj
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("POST")
        .to_string();
    let path = obj
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if path.starts_with("/metrics") {
        return None;
    }
    let sticky_key = text("key");
    let session_id = text("session_id").or_else(|| sticky_key.clone());
    let id = match text("id") {
        Some(existing) => existing,
        None => {
            let mut h = Sha256::new();
            match source_line {
                Some((file_id, line_no, raw_line)) => {
                    // Combine rotation-stable file identity (dev+ino), 1-based line number, and
                    // raw line bytes so distinct ID-less records across current and rotated logs
                    // never collide while remaining idempotent across log rotation.
                    h.update(format!("fileline:{file_id}:{line_no}:{raw_line}"));
                }
                None => {
                    h.update(b"live:");
                    if let Ok(serialized) = serde_json::to_vec(obj) {
                        h.update(&serialized);
                    }
                }
            }
            hex::encode(&h.finalize()[..12])
        }
    };

    let cached_tokens = uint("cached_tokens");
    let (prompt_tokens, prompt_tokens_incomplete) =
        PromptTokenCount::of(&path, cached_tokens, uint).columns();

    Some(RequestStatsRow {
        id,
        ts_start,
        ts_end,
        method,
        path,
        model: text("model"),
        swarm: text("swarm"),
        member: text("member"),
        session_id,
        sticky_key,
        api_key_id: text("api_key_id"),
        client: text("client"),
        ua: text("ua"),
        group_name: text("group"),
        mode: text("mode"),
        status: obj.get("status").and_then(Value::as_i64),
        is_error: obj.get("error").and_then(Value::as_bool).unwrap_or(false),
        prompt_tokens,
        cached_tokens,
        completion_tokens: uint("completion_tokens"),
        ttfb_ms: finite("ttfb_ms"),
        ttft_ms: finite("ttft_ms"),
        dur_ms: finite("dur_ms"),
        total_ms: finite("total_ms"),
        bytes_in: uint("bytes_in").unwrap_or(0),
        bytes_out: uint("bytes_out").unwrap_or(0),
        active_wh: finite("active_wh").filter(|v| *v >= 0.0),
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

/// One column constraint of a history query.
#[derive(Debug, Clone, Copy)]
enum FieldFilter<'a> {
    Any,
    /// The column is SQL `NULL`.
    Missing,
    Eq(&'a str),
}

impl<'a> FieldFilter<'a> {
    fn new(value: Option<&'a str>, missing: bool) -> Self {
        match (missing, value) {
            (true, _) => Self::Missing,
            (false, Some(v)) => Self::Eq(v),
            (false, None) => Self::Any,
        }
    }
}

impl SqlFilter {
    fn since(since: Option<f64>) -> Self {
        let mut f = Self::default();
        if let Some(s) = since {
            f.push_cmp("ts_end >= ?", rusqlite::types::Value::Real(s));
        }
        f
    }

    fn for_query(q: &HistoryQuery, since: Option<f64>) -> Self {
        let mut f = Self::since(since);
        f.push_field("model", FieldFilter::new(q.model.as_deref(), q.model_missing));
        f.push_field("swarm", FieldFilter::new(q.swarm.as_deref(), false));
        f.push_field(
            "member",
            FieldFilter::new(q.member.as_deref(), q.member_missing),
        );
        f.push_field(
            "COALESCE(session_id, sticky_key)",
            FieldFilter::new(q.session.as_deref(), false),
        );
        let key_filter = match q.api_key_id.as_deref() {
            Some("su") => FieldFilter::Missing,
            other => FieldFilter::new(other, false),
        };
        f.push_field("api_key_id", key_filter);
        f
    }

    fn push_field(&mut self, column: &str, filter: FieldFilter<'_>) {
        match filter {
            FieldFilter::Any => {}
            FieldFilter::Missing => self.clauses.push(format!("{column} IS NULL")),
            FieldFilter::Eq(value) => self.push_cmp(
                &format!("{column} = ?"),
                rusqlite::types::Value::Text(value.to_string()),
            ),
        }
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

#[cfg(test)]
thread_local! {
    static HISTORY_STATEMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Tallies one history statement. `query_one` and `query_vec` call it, so tests can bound how
/// many `execute_history_query` runs.
fn count_statement() {
    #[cfg(test)]
    HISTORY_STATEMENTS.with(|n| n.set(n.get() + 1));
}

fn query_one<T>(
    conn: &Connection,
    sql: &str,
    params: &[&dyn ToSql],
    f: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    count_statement();
    conn.query_row(sql, params, f)
}

fn query_scalar<T: rusqlite::types::FromSql>(conn: &Connection, sql: &str) -> Result<T, String> {
    query_one(conn, sql, &[], |row| row.get(0)).map_err(|e| format!("stats query error: {e}"))
}

fn query_vec<T>(
    conn: &Connection,
    sql: &str,
    params: &[&dyn ToSql],
    label: &str,
    f: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, String> {
    count_statement();
    let mut stmt = conn
        .prepare_cached(sql)
        .map_err(|e| format!("{label} prepare error: {e}"))?;
    let rows = stmt
        .query_map(params, f)
        .map_err(|e| format!("{label} query error: {e}"))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{label} row error: {e}"))
}

fn col_i64(row: &rusqlite::Row<'_>, idx: usize) -> rusqlite::Result<i64> {
    Ok(row.get::<_, Option<i64>>(idx)?.unwrap_or(0))
}

fn col_f64(row: &rusqlite::Row<'_>, idx: usize) -> rusqlite::Result<f64> {
    Ok(row.get::<_, Option<f64>>(idx)?.unwrap_or(0.0))
}

/// Aggregates selected by `CORE_AGG_SQL`, shared by the summary and every breakdown query.
struct CoreAgg {
    requests: i64,
    errors: i64,
    prompt: i64,
    cached: i64,
    uncached: i64,
    unknown_cache: i64,
    known_prompt: i64,
    completion: i64,
    dec_tok: i64,
    dec_s: f64,
    wh_raw: f64,
    wh_count: i64,
}

fn read_core_agg(row: &rusqlite::Row<'_>, c: usize) -> rusqlite::Result<CoreAgg> {
    Ok(CoreAgg {
        requests: col_i64(row, c)?,
        errors: col_i64(row, c + 1)?,
        prompt: col_i64(row, c + 2)?,
        cached: col_i64(row, c + 3)?,
        uncached: col_i64(row, c + 4)?,
        unknown_cache: col_i64(row, c + 5)?,
        known_prompt: col_i64(row, c + 6)?,
        completion: col_i64(row, c + 7)?,
        dec_tok: col_i64(row, c + 8)?,
        dec_s: col_f64(row, c + 9)?,
        wh_raw: col_f64(row, c + 10)?,
        wh_count: col_i64(row, c + 11)?,
    })
}

impl CoreAgg {
    fn attributed_wh(&self) -> Option<f64> {
        (self.wh_count > 0).then_some(self.wh_raw)
    }

    fn cache_hit_rate(&self) -> Option<f64> {
        (self.known_prompt > 0).then_some(self.cached as f64 / self.known_prompt as f64)
    }

    fn decode_tps(&self) -> Option<f64> {
        (self.dec_s > 0.0 && self.dec_tok > 0).then_some(self.dec_tok as f64 / self.dec_s)
    }
}

fn core_agg_json(agg: &CoreAgg, rate: f64) -> serde_json::Map<String, Value> {
    let wh = agg.attributed_wh();
    let Value::Object(map) = json!({
        "requests": agg.requests,
        "errors": agg.errors,
        "prompt_tokens": agg.prompt,
        "cached_tokens": agg.cached,
        "uncached_tokens": agg.uncached,
        "unknown_cache_tokens": agg.unknown_cache,
        "completion_tokens": agg.completion,
        "total_tokens": agg.prompt + agg.completion,
        "cache_hit_rate": agg.cache_hit_rate(),
        "decode_tps": agg.decode_tps(),
        "attributed_active_wh": wh,
        "est_usd": wh.map(|w| (w / 1000.0) * rate),
    }) else {
        unreachable!("json! object literal")
    };
    map
}

/// Assemble `head` keys, the core aggregate keys, then `tail` keys into one JSON object.
fn agg_row(head: Value, agg: &CoreAgg, rate: f64, tail: Value) -> Value {
    let mut map = match head {
        Value::Object(map) => map,
        _ => serde_json::Map::new(),
    };
    map.extend(core_agg_json(agg, rate));
    if let Value::Object(tail) = tail {
        map.extend(tail);
    }
    Value::Object(map)
}

fn execute_history_query(
    conn: &Connection,
    q: &HistoryQuery,
    electricity_usd_per_kwh: f64,
    telemetry: &GapTelemetry,
) -> Result<Value, String> {
    let now = q.now;
    let (first_request_ts, total_requests_in_db): (Option<f64>, i64) =
        if let (true, Some(key_id)) = (q.scoped_to_key, q.api_key_id.as_deref()) {
            query_one(
                conn,
                "SELECT MIN(ts_end), COUNT(*) FROM requests WHERE api_key_id = ?1",
                params![key_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(|e| format!("scoped coverage query error: {e}"))?
        } else {
            (
                query_scalar(conn, "SELECT MIN(ts_end) FROM requests")?,
                query_scalar(conn, "SELECT COUNT(*) FROM requests")?,
            )
        };
    let first_power_ts = if q.scoped_to_key {
        None
    } else {
        query_scalar::<Option<i64>>(conn, "SELECT MIN(minute_ts) FROM power_minutes")?
            .map(|v| v as f64)
    };

    let pending = telemetry.snapshot_unpersisted();
    let gap_requests = read_meta_u64(conn, "gap_requests")?.saturating_add(pending.requests);
    let gap_power_deltas =
        read_meta_u64(conn, "gap_power_deltas")?.saturating_add(pending.power_deltas);
    let backfill_incomplete =
        read_meta_u64(conn, "backfill_incomplete")? != 0 || pending.backfill_incomplete();
    let last_gap_ts_raw = read_meta_u64(conn, "last_gap_ts")?.max(pending.last_gap_ts);
    let last_gap_ts = (last_gap_ts_raw > 0).then_some(last_gap_ts_raw as f64);
    let write_errors = telemetry.write_errors.load(Ordering::Relaxed);
    let last_write_error = telemetry.last_error();
    let persistence_complete =
        gap_requests == 0 && gap_power_deltas == 0 && !backfill_incomplete && write_errors == 0;

    let since: Option<f64> = q.window.duration_s().map(|d| now - d);
    let span_s = match since {
        Some(s) => (now - s).max(1.0),
        None => [first_request_ts, first_power_ts]
            .into_iter()
            .flatten()
            .reduce(f64::min)
            .map_or(3600.0, |e| (now - e).max(60.0)),
    };
    let bucket_s = q.window.bucket_s(span_s);

    let filter = SqlFilter::for_query(q, since);
    let where_sql = filter.where_sql();
    let params_vec = filter.as_params();

    let summary_sql = format!(
        "SELECT {CORE_AGG_SQL},
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL AND ttft_ms IS NOT NULL AND ttft_ms > 0 THEN MAX(prompt_tokens - cached_tokens, 0) ELSE 0 END),
            SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL AND ttft_ms IS NOT NULL AND ttft_ms > 0 AND MAX(prompt_tokens - cached_tokens, 0) > 0 THEN ttft_ms / 1000.0 ELSE 0.0 END),
            SUM(bytes_in),
            SUM(bytes_out),
            COUNT(ttft_ms),
            SUM(CASE WHEN prompt_tokens_incomplete != 0 THEN 1 ELSE 0 END)
         FROM requests WHERE {where_sql}"
    );
    let (agg, pre_tok_sum, pre_s_sum, bytes_in, bytes_out, ttft_count, incomplete_prompt_requests) =
        query_one(conn, &summary_sql, &params_vec, |row| {
            Ok((
                read_core_agg(row, 0)?,
                col_i64(row, 12)?,
                col_f64(row, 13)?,
                col_i64(row, 14)?,
                col_i64(row, 15)?,
                col_i64(row, 16)?,
                col_i64(row, 17)?,
            ))
        })
        .map_err(|e| format!("stats summary query error: {e}"))?;

    let ttft_p50_ms = query_percentile(conn, &where_sql, &params_vec, ttft_count, 0.50)?;
    let ttft_p90_ms = query_percentile(conn, &where_sql, &params_vec, ttft_count, 0.90)?;

    // Cluster power totals over the same window (prorating any partial boundary minute).
    let (pmin, frac) = since.map_or((i64::MIN, 1.0), |s| {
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
    ) = query_one(
        conn,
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
    .map_err(|e| format!("power summary query error: {e}"))?;

    let has_cluster_power = !q.scoped_to_key && power_measured_s > 0.0;
    let attributed_active_wh = agg.attributed_wh();
    let total_tokens = agg.prompt + agg.completion;
    let is_filtered = q.scoped_to_key
        || q.api_key_id.is_some()
        || q.model.is_some()
        || q.model_missing
        || q.swarm.is_some()
        || q.member.is_some()
        || q.member_missing
        || q.session.is_some();

    let effective_wh_for_rate = if !is_filtered && has_cluster_power {
        Some(cluster_total_wh)
    } else {
        attributed_active_wh
    };
    let wh_per_mtok = effective_wh_for_rate
        .filter(|_| total_tokens > 0)
        .map(|wh| wh * 1_000_000.0 / (total_tokens as f64));
    let cluster_est_usd =
        has_cluster_power.then_some((cluster_total_wh / 1000.0) * electricity_usd_per_kwh);
    let attributed_est_usd = attributed_active_wh.map(|wh| (wh / 1000.0) * electricity_usd_per_kwh);

    let series = query_time_series(
        conn,
        &where_sql,
        &params_vec,
        since,
        now,
        span_s,
        bucket_s,
        (pmin, frac),
        !q.scoped_to_key,
    )?;
    let by_model = query_by_model(conn, &where_sql, &params_vec, electricity_usd_per_kwh)?;
    let by_swarm = query_by_swarm(conn, &where_sql, &params_vec, electricity_usd_per_kwh)?;
    let by_session = query_by_session(conn, &where_sql, &params_vec, electricity_usd_per_kwh)?;
    let by_key = if q.scoped_to_key {
        Vec::new()
    } else {
        query_by_key(conn, &where_sql, &params_vec, electricity_usd_per_kwh)?
    };
    let traffic_flow = query_traffic_flow(conn, &where_sql, &params_vec, q.scoped_to_key)?;
    // Filter options are scoped by the time window (and forced key when non-su).
    let filter_options =
        query_filter_options(conn, since, q.scoped_to_key.then_some(q.api_key_id.as_deref()).flatten())?;

    let prefill_tps = (pre_s_sum > 0.0 && pre_tok_sum > 0).then_some(pre_tok_sum as f64 / pre_s_sum);
    let error_rate = if agg.requests > 0 {
        agg.errors as f64 / agg.requests as f64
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
            "api_key_id": q.api_key_id,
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
            "requests": agg.requests,
            "errors": agg.errors,
            "error_rate": error_rate,
            "prompt_tokens": agg.prompt,
            "prompt_tokens_complete": incomplete_prompt_requests == 0,
            "incomplete_prompt_requests": incomplete_prompt_requests,
            "cached_tokens": agg.cached,
            "uncached_tokens": agg.uncached,
            "unknown_cache_tokens": agg.unknown_cache,
            "known_cache_prompt_tokens": agg.known_prompt,
            "completion_tokens": agg.completion,
            "total_tokens": total_tokens,
            "cache_hit_rate": agg.cache_hit_rate(),
            "decode_tps": agg.decode_tps(),
            "prefill_tps": prefill_tps,
            "ttft_p50_ms": ttft_p50_ms,
            "ttft_p90_ms": ttft_p90_ms,
            "bytes_in": bytes_in,
            "bytes_out": bytes_out,
            "cluster_total_wh": has_cluster_power.then_some(cluster_total_wh),
            "cluster_active_wh": has_cluster_power.then_some(cluster_active_wh),
            "cluster_idle_wh": has_cluster_power.then_some(cluster_idle_wh),
            "attributed_active_wh": attributed_active_wh,
            "attributed_requests": agg.wh_count,
            "wh_per_mtok": wh_per_mtok,
            "cluster_est_usd": cluster_est_usd,
            "attributed_est_usd": attributed_est_usd,
        },
        "series": series,
        "by_model": by_model,
        "by_swarm": by_swarm,
        "by_session": by_session,
        "by_key": by_key,
        "traffic_flow": traffic_flow,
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
    query_one(conn, &sql, params_vec, |row| row.get(0))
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
    attributed_active_wh: Option<f64>,
    cluster_power: Option<ClusterBucketPower>,
}

#[derive(Default)]
struct ClusterBucketPower {
    active_wh: f64,
    idle_wh: f64,
    watts_ws: f64,
    measured_s: f64,
    /// Some minute in the bucket has no trustworthy measured duration.
    watts_unknown: bool,
}

impl ClusterBucketPower {
    fn avg_watts(&self) -> Option<f64> {
        (!self.watts_unknown && self.measured_s > 0.0).then_some(self.watts_ws / self.measured_s)
    }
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
    (pmin, frac): (i64, f64),
    include_cluster_power: bool,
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
    query_vec(conn, &req_sql, params_vec, "series", |row| {
        if let Some(entry) = buckets.get_mut(&row.get::<_, i64>(0)?) {
            entry.requests += col_i64(row, 1)?;
            entry.errors += col_i64(row, 2)?;
            entry.cached_tokens += col_i64(row, 3)?;
            entry.uncached_tokens += col_i64(row, 4)?;
            entry.unknown_cache_tokens += col_i64(row, 5)?;
            entry.completion_tokens += col_i64(row, 6)?;
            if col_i64(row, 8)? > 0 {
                *entry.attributed_active_wh.get_or_insert(0.0) += col_f64(row, 7)?;
            }
        }
        Ok(())
    })?;

    // Power series overlay (skipped for key-scoped client queries):
    if !include_cluster_power {
        // Leave cluster_power as None for all buckets.
    } else if bucket_s < 60 {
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
        query_vec(
            conn,
            &p10_sql,
            params![start_bucket],
            "power_10s series",
            |r| {
                if let Some(entry) = buckets.get_mut(&r.get::<_, i64>(0)?) {
                    let power = entry.cluster_power.get_or_insert_default();
                    power.active_wh += r.get::<_, f64>(1)?;
                    power.idle_wh += r.get::<_, f64>(2)?;
                    power.watts_ws += r.get::<_, f64>(3)?;
                    power.measured_s += r.get::<_, f64>(4)?;
                }
                Ok(())
            },
        )?;
    } else {
        let sql = "SELECT pm.minute_ts, SUM(pm.active_wh), SUM(pm.idle_wh), SUM(pm.watts_sum),
                    CASE
                        WHEN c.measured_s IS NOT NULL THEN c.measured_s
                        WHEN COUNT(*) = 1 THEN MAX(pm.measured_s)
                        WHEN MIN(pm.measured_s) >= 59.5 THEN MAX(pm.measured_s)
                        ELSE NULL
                    END
             FROM power_minutes pm
             LEFT JOIN power_minute_coverage c ON c.minute_ts = pm.minute_ts
             WHERE pm.minute_ts >= ?1
             GROUP BY pm.minute_ts";
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<()> {
            let minute_ts: i64 = r.get(0)?;
            let scale = if minute_ts == pmin { frac } else { 1.0 };
            if let Some(entry) = buckets.get_mut(&(minute_ts.div_euclid(bucket_s) * bucket_s)) {
                let power = entry.cluster_power.get_or_insert_default();
                power.active_wh += r.get::<_, f64>(1)? * scale;
                power.idle_wh += r.get::<_, f64>(2)? * scale;
                match r.get::<_, Option<f64>>(4)? {
                    Some(c) => {
                        power.watts_ws += r.get::<_, f64>(3)? * scale;
                        power.measured_s += (c * scale).clamp(0.0, 60.0);
                    }
                    None => power.watts_unknown = true,
                }
            }
            Ok(())
        };
        query_vec(conn, sql, params![pmin], "power series", map_row)?;
    }

    Ok(buckets
        .into_iter()
        .map(|(ts, b)| {
            let power = b.cluster_power.as_ref();
            json!({
                "ts": ts,
                "requests": b.requests,
                "errors": b.errors,
                "cached_tokens": b.cached_tokens,
                "uncached_tokens": b.uncached_tokens,
                "unknown_cache_tokens": b.unknown_cache_tokens,
                "completion_tokens": b.completion_tokens,
                "attributed_active_wh": b.attributed_active_wh,
                "cluster_active_wh": power.map(|p| p.active_wh),
                "cluster_idle_wh": power.map(|p| p.idle_wh),
                "avg_watts": power.and_then(ClusterBucketPower::avg_watts),
            })
        })
        .collect())
}

fn query_by_model(
    conn: &Connection,
    where_sql: &str,
    params_vec: &[&dyn ToSql],
    rate: f64,
) -> Result<Vec<Value>, String> {
    let sql = format!(
        "SELECT model, {CORE_AGG_SQL}, MAX(ts_end)
         FROM requests
         WHERE {where_sql}
         GROUP BY model
         ORDER BY {TOP_TOKENS_ORDER_SQL}, COUNT(*) DESC
         LIMIT 100"
    );
    query_vec(conn, &sql, params_vec, "by_model", |row| {
        Ok(agg_row(
            json!({ "model": row.get::<_, Option<String>>(0)? }),
            &read_core_agg(row, 1)?,
            rate,
            json!({ "last_ts": col_f64(row, 13)? }),
        ))
    })
}

fn query_by_swarm(
    conn: &Connection,
    where_sql: &str,
    params_vec: &[&dyn ToSql],
    rate: f64,
) -> Result<Vec<Value>, String> {
    // 1. Fetch the top 100 swarms first so the member and model queries are strictly bounded.
    let sql = format!(
        "SELECT swarm, COUNT(DISTINCT member), COUNT(DISTINCT COALESCE(session_id, sticky_key)),
            {CORE_AGG_SQL},
            MIN(ts_start),
            MAX(ts_end)
         FROM requests
         WHERE {where_sql} AND swarm IS NOT NULL
         GROUP BY swarm
         ORDER BY {TOP_TOKENS_ORDER_SQL}, COUNT(*) DESC
         LIMIT 100"
    );
    let swarms = query_vec(conn, &sql, params_vec, "by_swarm", |row| {
        Ok((
            row.get::<_, String>(0)?,
            col_i64(row, 1)?,
            col_i64(row, 2)?,
            read_core_agg(row, 3)?,
            col_f64(row, 15)?,
            col_f64(row, 16)?,
        ))
    })?;

    if swarms.is_empty() {
        return Ok(Vec::new());
    }

    // 2. Members (<=50 top per swarm) and distinct models (<=50 per swarm) for every returned
    //    swarm in one statement each, so the statement count stays flat as swarms grow.
    let mut sw_params = params_vec.to_vec();
    sw_params.extend(swarms.iter().map(|(sw, ..)| sw as &dyn ToSql));
    let in_swarms = vec!["?"; swarms.len()].join(", ");
    // Both statements stream every group and cap per swarm here: a window function over the
    // same groups cost more than the per-swarm queries it replaced.
    let models_sql = format!(
        "SELECT swarm, model
         FROM requests
         WHERE {where_sql} AND swarm IN ({in_swarms}) AND model IS NOT NULL
         GROUP BY swarm, model
         ORDER BY swarm, model"
    );
    let mut models: HashMap<String, Vec<String>> = HashMap::new();
    query_vec(conn, &models_sql, &sw_params, "by_swarm models", |row| {
        let seen = models.entry(row.get(0)?).or_default();
        if seen.len() < MAX_SWARM_MODELS_PER_ROW {
            seen.push(row.get(1)?);
        }
        Ok(())
    })?;

    let member_sql = format!(
        "SELECT member, {CORE_AGG_SQL},
            MIN(ts_start),
            MAX(ts_end),
            COUNT(DISTINCT COALESCE(session_id, sticky_key)),
            swarm
         FROM requests
         WHERE {where_sql} AND swarm IN ({in_swarms})
         GROUP BY swarm, member
         ORDER BY swarm, {TOP_TOKENS_ORDER_SQL}, COUNT(*) DESC, member"
    );
    let mut members: HashMap<String, Vec<Value>> = HashMap::new();
    query_vec(conn, &member_sql, &sw_params, "by_swarm member", |row| {
        let top = members.entry(row.get(16)?).or_default();
        if top.len() < MAX_SWARM_MEMBERS_PER_ROW {
            top.push(agg_row(
                json!({
                    "member": row.get::<_, Option<String>>(0)?,
                    "sessions_count": col_i64(row, 15)?,
                }),
                &read_core_agg(row, 1)?,
                rate,
                json!({ "first_ts": col_f64(row, 13)?, "last_ts": col_f64(row, 14)? }),
            ));
        }
        Ok(())
    })?;

    Ok(swarms
        .into_iter()
        .map(|(sw, members_cnt, sessions_cnt, agg, first_ts, last_ts)| {
            let models = models.remove(&sw).unwrap_or_default();
            let members = members.remove(&sw).unwrap_or_default();
            agg_row(
                json!({
                    "swarm": sw,
                    "models": models,
                    "members_count": members_cnt,
                    "sessions_count": sessions_cnt,
                }),
                &agg,
                rate,
                json!({ "first_ts": first_ts, "last_ts": last_ts, "members": members }),
            )
        })
        .collect())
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
            {CORE_AGG_SQL},
            MIN(ts_start),
            MAX(ts_end)
         FROM requests
         WHERE {where_sql} AND COALESCE(session_id, sticky_key) IS NOT NULL
         GROUP BY sid
         ORDER BY {TOP_TOKENS_ORDER_SQL}, MAX(ts_end) DESC
         LIMIT 200"
    );
    query_vec(conn, &sql, params_vec, "by_session", |row| {
        Ok(agg_row(
            json!({
                "session_id": row.get::<_, String>(0)?,
                "swarm": row.get::<_, Option<String>>(1)?,
                "member": row.get::<_, Option<String>>(2)?,
                "model": row.get::<_, Option<String>>(3)?,
                "ua": row.get::<_, Option<String>>(4)?,
            }),
            &read_core_agg(row, 5)?,
            rate,
            json!({ "first_ts": col_f64(row, 17)?, "last_ts": col_f64(row, 18)? }),
        ))
    })
}

fn query_by_key(
    conn: &Connection,
    where_sql: &str,
    params_vec: &[&dyn ToSql],
    rate: f64,
) -> Result<Vec<Value>, String> {
    let sql = format!(
        "SELECT COALESCE(api_key_id, 'su'), {CORE_AGG_SQL}, MAX(ts_end)
         FROM requests
         WHERE {where_sql}
         GROUP BY COALESCE(api_key_id, 'su')
         ORDER BY {TOP_TOKENS_ORDER_SQL}, COUNT(*) DESC
         LIMIT 256"
    );
    query_vec(conn, &sql, params_vec, "by_key", |row| {
        let key_id: String = row.get(0)?;
        Ok(agg_row(
            json!({ "api_key_id": key_id }),
            &read_core_agg(row, 1)?,
            rate,
            json!({ "last_ts": col_f64(row, 13)? }),
        ))
    })
}

const MAX_TRAFFIC_FLOW_PATHS: usize = 120;

fn is_loopback_client(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if let Ok(ip) = trimmed.parse::<std::net::IpAddr>() {
        return match ip {
            std::net::IpAddr::V4(v4) => v4.is_loopback(),
            std::net::IpAddr::V6(v6) => {
                v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
            }
        };
    }
    false
}

fn normalize_ua_family(raw: Option<&str>) -> Option<String> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let token = s
        .split(|c: char| c.is_whitespace() || c == '/' || c == '(' || c == ';')
        .find(|part| !part.is_empty())?;
    let lower = token.to_ascii_lowercase();
    let canonical = match lower.as_str() {
        "omp" => "omp",
        "claude" | "claude-code" | "claude-cli" => "claude",
        "codex" | "codex-cli" => "codex",
        "python-urllib" | "python-httpx" | "python-requests" | "python" | "aiohttp" => "python",
        "curl" => "curl",
        "agent-local-bench" => "bench",
        "openai" | "openai-python" | "openai-js" => "openai-sdk",
        "anthropic" | "anthropic-python" | "anthropic-js" => "anthropic-sdk",
        "undici" | "node" | "node-fetch" => "node",
        "bun" => "bun",
        "go-http-client" => "go",
        "reqwest" => "rust",
        "mozilla" => "browser",
        _ => {
            let cleaned: String = token
                .chars()
                .filter(|c| !c.is_control())
                .take(24)
                .collect();
            return (!cleaned.is_empty()).then_some(cleaned);
        }
    };
    Some(canonical.to_string())
}

fn classify_server_kind(group: Option<&str>) -> &'static str {
    let Some(g) = group.map(str::trim).filter(|s| !s.is_empty()) else {
        return "unrouted";
    };
    let bytes = g.as_bytes();
    if bytes.len() >= 2 && bytes[0] == b'M' && bytes[1..].iter().all(u8::is_ascii_digit) {
        return "sidecar";
    }
    "primary"
}

#[derive(Debug, Default, Clone)]
struct FlowPathAgg {
    client_id: String,
    client: String,
    client_kind: &'static str,
    api_key_id: Option<String>,
    route: String,
    route_kind: &'static str,
    server: String,
    server_kind: &'static str,
    model: String,
    requests: i64,
    errors: i64,
    prompt_tokens: i64,
    cached_tokens: i64,
    completion_tokens: i64,
}

impl FlowPathAgg {
    fn total_tokens(&self) -> i64 {
        self.prompt_tokens.saturating_add(self.completion_tokens)
    }

    fn add_counts(&mut self, reqs: i64, errs: i64, prompt: i64, cached: i64, comp: i64) {
        self.requests = self.requests.saturating_add(reqs);
        self.errors = self.errors.saturating_add(errs);
        self.prompt_tokens = self.prompt_tokens.saturating_add(prompt);
        self.cached_tokens = self.cached_tokens.saturating_add(cached);
        self.completion_tokens = self.completion_tokens.saturating_add(comp);
    }

    fn to_json(&self) -> Value {
        json!({
            "client_id": self.client_id,
            "client": self.client,
            "client_kind": self.client_kind,
            "api_key_id": self.api_key_id,
            "route": self.route,
            "route_kind": self.route_kind,
            "server": self.server,
            "server_kind": self.server_kind,
            "model": self.model,
            "requests": self.requests,
            "errors": self.errors,
            "prompt_tokens": self.prompt_tokens,
            "cached_tokens": self.cached_tokens,
            "completion_tokens": self.completion_tokens,
            "tokens": self.total_tokens(),
        })
    }
}

fn query_traffic_flow(
    conn: &Connection,
    where_sql: &str,
    params_vec: &[&dyn ToSql],
    scoped_to_key: bool,
) -> Result<Value, String> {
    let sql = format!(
        "SELECT
            api_key_id,
            client,
            ua,
            swarm,
            group_name,
            model,
            COUNT(*),
            SUM(CASE WHEN is_error != 0 THEN 1 ELSE 0 END),
            SUM(COALESCE(prompt_tokens, 0)),
            COALESCE(SUM(CASE WHEN prompt_tokens_incomplete = 0 AND prompt_tokens IS NOT NULL AND cached_tokens IS NOT NULL THEN MIN(cached_tokens, prompt_tokens) ELSE 0 END), 0),
            SUM(COALESCE(completion_tokens, 0))
         FROM requests
         WHERE {where_sql}
         GROUP BY api_key_id, client, ua, swarm, group_name, model"
    );

    let mut merged: HashMap<(String, String, String, String), FlowPathAgg> = HashMap::new();
    let mut total_requests: i64 = 0;
    let mut total_errors: i64 = 0;
    let mut total_tokens: i64 = 0;

    query_vec(conn, &sql, params_vec, "traffic_flow", |row| {
        let api_key_id: Option<String> = row.get(0)?;
        let client_raw: Option<String> = row.get(1)?;
        let ua_raw: Option<String> = row.get(2)?;
        let swarm_raw: Option<String> = row.get(3)?;
        let group_raw: Option<String> = row.get(4)?;
        let model_raw: Option<String> = row.get(5)?;
        let reqs = col_i64(row, 6)?;
        let errs = col_i64(row, 7)?;
        let prompt = col_i64(row, 8)?;
        let cached = col_i64(row, 9)?;
        let comp = col_i64(row, 10)?;

        total_requests = total_requests.saturating_add(reqs);
        total_errors = total_errors.saturating_add(errs);
        total_tokens = total_tokens.saturating_add(prompt.saturating_add(comp));

        let ua_fam = normalize_ua_family(ua_raw.as_deref());
        let remote_ip = client_raw
            .as_deref()
            .map(str::trim)
            .filter(|ip| !ip.is_empty() && !is_loopback_client(ip))
            .map(String::from);

        let (client_id, client, client_kind, key_ref) = if !scoped_to_key {
            if let Some(kid) = api_key_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                (
                    format!("key:{kid}"),
                    kid.to_string(),
                    "key",
                    Some(kid.to_string()),
                )
            } else if let Some(ip) = remote_ip {
                (format!("ip:{ip}"), ip, "ip", None)
            } else if let Some(ref fam) = ua_fam {
                (format!("ua:{fam}"), fam.clone(), "ua", None)
            } else {
                ("local".to_string(), "local".to_string(), "local", None)
            }
        } else if let Some(ip) = remote_ip {
            (format!("ip:{ip}"), ip, "ip", None)
        } else if let Some(ref fam) = ua_fam {
            (format!("ua:{fam}"), fam.clone(), "ua", None)
        } else {
            ("local".to_string(), "local".to_string(), "local", None)
        };

        let (route, route_kind) = if let Some(sw) = swarm_raw
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            (sw.to_string(), "swarm")
        } else if matches!(client_kind, "key" | "ip") {
            if let Some(fam) = ua_fam {
                (fam, "ua")
            } else {
                ("(direct)".to_string(), "direct")
            }
        } else {
            ("(direct)".to_string(), "direct")
        };

        let server_kind = classify_server_kind(group_raw.as_deref());
        let server = group_raw
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("(no backend)")
            .to_string();
        let model = model_raw
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("(no model)")
            .to_string();

        let key = (client_id.clone(), route.clone(), server.clone(), model.clone());
        let entry = merged.entry(key).or_insert_with(|| FlowPathAgg {
            client_id,
            client,
            client_kind,
            api_key_id: key_ref,
            route,
            route_kind,
            server,
            server_kind,
            model,
            ..Default::default()
        });
        entry.add_counts(reqs, errs, prompt, cached, comp);
        Ok(())
    })?;

    let mut rows: Vec<FlowPathAgg> = merged.into_values().collect();
    // Keep union of top paths by requests and top paths by tokens so toggling either
    // metric stays sharp even on busy clusters with 100+ swarms.
    let mut kept_indices: HashSet<usize> = HashSet::new();
    let per_metric = (MAX_TRAFFIC_FLOW_PATHS * 3) / 4;
    let mut by_req: Vec<usize> = (0..rows.len()).collect();
    by_req.sort_by(|&a, &b| {
        rows[b]
            .requests
            .cmp(&rows[a].requests)
            .then_with(|| rows[b].total_tokens().cmp(&rows[a].total_tokens()))
            .then_with(|| rows[a].client_id.cmp(&rows[b].client_id))
            .then_with(|| rows[a].route.cmp(&rows[b].route))
    });
    for &idx in by_req.iter().take(per_metric) {
        kept_indices.insert(idx);
    }
    let mut by_tok: Vec<usize> = (0..rows.len()).collect();
    by_tok.sort_by(|&a, &b| {
        rows[b]
            .total_tokens()
            .cmp(&rows[a].total_tokens())
            .then_with(|| rows[b].requests.cmp(&rows[a].requests))
            .then_with(|| rows[a].client_id.cmp(&rows[b].client_id))
            .then_with(|| rows[a].route.cmp(&rows[b].route))
    });
    for &idx in by_tok.iter().take(per_metric) {
        if kept_indices.len() >= MAX_TRAFFIC_FLOW_PATHS {
            break;
        }
        kept_indices.insert(idx);
    }

    let mut kept: Vec<FlowPathAgg> = Vec::with_capacity(kept_indices.len() + 4);
    let mut overflow: HashMap<(String, String), FlowPathAgg> = HashMap::new();
    for (idx, item) in rows.drain(..).enumerate() {
        if kept_indices.contains(&idx) {
            kept.push(item);
        } else {
            let okey = (item.server.clone(), item.model.clone());
            let entry = overflow.entry(okey).or_insert_with(|| FlowPathAgg {
                client_id: "other".to_string(),
                client: "(other)".to_string(),
                client_kind: "other",
                api_key_id: None,
                route: "(other)".to_string(),
                route_kind: "other",
                server: item.server.clone(),
                server_kind: item.server_kind,
                model: item.model.clone(),
                ..Default::default()
            });
            entry.add_counts(
                item.requests,
                item.errors,
                item.prompt_tokens,
                item.cached_tokens,
                item.completion_tokens,
            );
        }
    }
    kept.extend(overflow.into_values());
    kept.sort_by(|a, b| {
        b.requests
            .cmp(&a.requests)
            .then_with(|| b.total_tokens().cmp(&a.total_tokens()))
            .then_with(|| a.client_id.cmp(&b.client_id))
            .then_with(|| a.route.cmp(&b.route))
    });

    Ok(json!({
        "total_requests": total_requests,
        "total_tokens": total_tokens,
        "total_errors": total_errors,
        "paths": kept.iter().map(FlowPathAgg::to_json).collect::<Vec<_>>(),
    }))
}

fn query_filter_options(
    conn: &Connection,
    since: Option<f64>,
    scoped_api_key_id: Option<&str>,
) -> Result<Value, String> {
    let mut base = SqlFilter::since(since);
    if let Some(kid) = scoped_api_key_id {
        base.push_field("api_key_id", FieldFilter::Eq(kid));
    }
    let where_sql = base.where_sql();
    let params_vec = base.as_params();

    let models = query_vec(
        conn,
        &format!(
            "SELECT model
             FROM requests WHERE {where_sql}
             GROUP BY model ORDER BY COUNT(*) DESC LIMIT 100"
        ),
        &params_vec,
        "filter models",
        |r| r.get::<_, Option<String>>(0),
    )?;
    let swarms = query_vec(
        conn,
        &format!(
            "SELECT swarm FROM requests
             WHERE {where_sql} AND swarm IS NOT NULL
             GROUP BY swarm ORDER BY MAX(ts_end) DESC LIMIT 100"
        ),
        &params_vec,
        "filter swarms",
        |r| r.get::<_, String>(0),
    )?;
    let sessions = query_vec(
        conn,
        &format!(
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
        ),
        &params_vec,
        "filter sessions",
        |r| {
            Ok(json!({
                "session_id": r.get::<_, String>(0)?,
                "swarm": r.get::<_, Option<String>>(1)?,
                "member": r.get::<_, Option<String>>(2)?,
                "ua": r.get::<_, Option<String>>(3)?,
                "requests": r.get::<_, i64>(4)?,
            }))
        },
    )?;

    let api_keys = if scoped_api_key_id.is_some() {
        Vec::new()
    } else {
        query_vec(
            conn,
            &format!(
                "SELECT COALESCE(api_key_id, 'su') AS kid, COUNT(*)
                 FROM requests
                 WHERE {where_sql}
                 GROUP BY kid
                 ORDER BY COUNT(*) DESC
                 LIMIT 256"
            ),
            &params_vec,
            "filter api_keys",
            |r| {
                Ok(json!({
                    "id": r.get::<_, String>(0)?,
                    "requests": r.get::<_, i64>(1)?,
                }))
            },
        )?
    };

    Ok(json!({
        "models": models,
        "swarms": swarms,
        "sessions": sessions,
        "api_keys": api_keys,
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
            api_key_id: None,
            client: None,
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
        store.attach_request_nodes("r1", vec!["studio1".to_string()], now - 10.0);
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
                api_key_id: None, scoped_to_key: false, now,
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
                api_key_id: None, scoped_to_key: false, now,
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
                api_key_id: None, scoped_to_key: false, now,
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
                api_key_id: None, scoped_to_key: false, now,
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
                api_key_id: None, scoped_to_key: false, now,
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
                api_key_id: None,
                scoped_to_key: false,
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
                api_key_id: None,
                scoped_to_key: false,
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
                api_key_id: None,
                scoped_to_key: false,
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
    fn backfill_failure_during_a_commit_stays_pending() {
        let telemetry = GapTelemetry::default();
        telemetry.record_backfill_incomplete("first");
        telemetry.record_dropped_batch(2, 0, "queue full");
        let in_commit = telemetry.snapshot_unpersisted();
        telemetry.record_backfill_incomplete("second");
        telemetry.record_dropped_batch(1, 3, "queue full");

        telemetry.mark_persisted(&in_commit);
        let left = telemetry.snapshot_unpersisted();
        assert!(left.backfill_incomplete(), "the second failure was never committed");
        assert_eq!((left.requests, left.power_deltas), (1, 3));

        telemetry.mark_backfill_recovered(&in_commit);
        assert!(telemetry.snapshot_unpersisted().backfill_incomplete());
        telemetry.mark_persisted(&left);
        assert!(telemetry.snapshot_unpersisted().is_empty());
    }

    #[test]
    fn concurrent_shutdowns_join_the_worker_once() {
        let store = StatsStore::open(None, 0.15).unwrap();
        std::thread::scope(|s| {
            let racers: Vec<_> = (0..4).map(|_| s.spawn(|| store.shutdown_checked())).collect();
            for racer in racers {
                assert_eq!(racer.join().unwrap(), Ok(()));
            }
        });
        assert!(matches!(
            *lock_unpoisoned(&store.worker),
            WorkerState::Stopped(_)
        ));
    }

    #[test]
    fn discard_request_attempt_removes_inflight_entry() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let t0 = 1_800_000_000.0;
        store.attach_request_nodes("r1", vec!["studio1".to_string()], t0);
        store.discard_request_attempt("r1", t0 + 1.0);
        assert!(!lock_unpoisoned(&store.live).inflight.contains_key("r1"));
        store.shutdown();
    }

    #[test]
    fn concurrent_requests_split_node_power_proportionally() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let t0 = 1_800_000_000.0;
        store.attach_request_nodes("r1", vec!["studio1".to_string()], t0);
        store.attach_request_nodes("r2", vec!["studio1".to_string()], t0);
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
        store.attach_request_nodes("short", vec!["studio1".to_string()], t0 + 0.9);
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
        store.attach_request_nodes("r1", vec!["studio1".to_string()], t0 + 1.0);
        store.attach_request_nodes("r2", vec!["studio1".to_string()], t0 + 1.0);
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
        store.attach_request_nodes("fast", vec!["studio1".to_string()], t0 + 0.2);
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
                api_key_id: None,
                scoped_to_key: false,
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
                api_key_id: None,
                scoped_to_key: false,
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
                api_key_id: None,
                scoped_to_key: false,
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
                api_key_id: None,
                scoped_to_key: false,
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
        store.attach_request_nodes("crossing", vec!["studio1".to_string()], t0 + 0.9);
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
                api_key_id: None,
                scoped_to_key: false,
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
                api_key_id: None,
                scoped_to_key: false,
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
                api_key_id: None,
                scoped_to_key: false,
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
        store.attach_request_nodes("r1", vec!["studio1".to_string()], t0);
        store.attach_request_nodes("r2", vec!["studio1".to_string()], t0);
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
                api_key_id: None,
                scoped_to_key: false,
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

        // Part 1: shutdown gives up at the join timeout while the worker sits in the 5s busy_timeout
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
            let res = store1.shutdown_checked_with_timeout(Duration::from_millis(200));
            assert!(res.is_err(), "shutdown_checked must return Err when DB is locked");
            assert!(
                t_start.elapsed() < Duration::from_secs(4),
                "shutdown must end at the join timeout, before even one 5s busy_timeout expires"
            );
            locker.execute_batch("ROLLBACK;").unwrap();
        }

        // Part 2: simulate an outage while running, then recover with only a read query -> gap persists in meta across restart
        {
            let store2 = StatsStore::open(Some(&db_path), 0.15).unwrap();
            // Simulate a dropped request recorded during an outage
            store2.telemetry.record_dropped_batch(3, 0, "simulated disk full");
            store2.telemetry.record_dropped_batch(0, 2, "simulated disk full");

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
                    api_key_id: None, scoped_to_key: false, now,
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
                    api_key_id: None, scoped_to_key: false, now,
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
        store.attach_request_nodes("r1", vec!["A".to_string()], m0 + 5.0);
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
                api_key_id: None,
                scoped_to_key: false,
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
        store.attach_request_nodes("r-m1", vec!["studio1".to_string()], m0 + 60.0);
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
                api_key_id: None,
                scoped_to_key: false,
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
                api_key_id: None,
                scoped_to_key: false,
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
                api_key_id: None,
                scoped_to_key: false,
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
        store.attach_request_nodes("r1", vec!["studio1".to_string()], t0);
        store.attach_request_nodes("r2", vec!["studio1".to_string()], t0);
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
        store.attach_request_nodes("r-absent", vec!["A".to_string()], m0 + 1.5);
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
                api_key_id: None,
                scoped_to_key: false,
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
                api_key_id: None,
                scoped_to_key: false,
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

    #[test]
    fn legacy_v1_id_migration_preserves_live_messages_columns_in_place() {
        let dir = TempDir::new().unwrap();
        let log_cur = dir.path().join("req.jsonl");
        let db_path = dir.path().join("stats.db");
        let line = concat!(
            r#"{"ts_start":1794594000.0,"ts_end":1794594001.0,"model":"claude-x","status":200,"error":false,"bytes_in":100,"bytes_out":200,"path":"/v1/messages","key":"k-msg","prompt_tokens":1000,"cached_tokens":500,"completion_tokens":40}"#,
            "\n"
        );
        let old_id = legacy_v1_id(
            1_794_594_000.0,
            1_794_594_001.0,
            "/v1/messages",
            100,
            200,
            Some("k-msg"),
        );
        {
            let conn = open_and_init_db(Some(&db_path)).unwrap();
            conn.execute(
                "INSERT INTO requests (id, ts_start, ts_end, method, path, model, status, is_error, prompt_tokens, cached_tokens, completion_tokens, bytes_in, bytes_out, active_wh, prompt_tokens_incomplete, provenance)
                 VALUES (?1, 1794594000.0, 1794594001.0, 'POST', '/v1/messages', 'claude-x', 200, 0, 1700, 500, 40, 100, 200, 0.09, 0, 'live')",
                params![old_id],
            )
            .unwrap();
        }
        std::fs::write(&log_cur, line).unwrap();

        let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
        store.schedule_backfill(&log_cur);
        let _ = store
            .query_history_blocking(HistoryQuery {
                window: StatsWindow::Lifetime,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                api_key_id: None,
                scoped_to_key: false,
                now: 1_795_000_000.0,
            })
            .unwrap();
        store.shutdown();

        let conn = Connection::open(&db_path).unwrap();
        let (pt, inc, prov, wh): (i64, i64, String, f64) = conn
            .query_row(
                "SELECT prompt_tokens, prompt_tokens_incomplete, provenance, active_wh FROM requests",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(pt, 1700);
        assert_eq!(inc, 0);
        assert_eq!(prov, "live");
        assert!((wh - 0.09).abs() < 1e-6);
    }

    fn upsert_msg(value: Option<&str>, generation: u64) -> (DbMsg, mpsc::Receiver<Result<u64, ()>>) {
        let (ack, ack_rx) = mpsc::sync_channel(1);
        let msg = DbMsg::UpsertMeta(MetaOp {
            key: MetaKey::SolverPosteriorV1,
            value: value.map(str::to_string),
            generation,
            ack: Some(ack),
        });
        (msg, ack_rx)
    }

    /// Run the actor over `msgs` queued before it starts, so they land in one batch.
    fn run_queued_actor(
        conn: Connection,
        msgs: Vec<DbMsg>,
        shutting_down: bool,
    ) -> Result<(), String> {
        let (tx, rx) = mpsc::sync_channel(DB_CHANNEL_CAP);
        for m in msgs {
            assert!(tx.try_send(m).is_ok());
        }
        drop(tx);
        run_db_actor(
            conn,
            rx,
            Arc::new(GapTelemetry::default()),
            Arc::new(AtomicBool::new(shutting_down)),
        )
    }

    #[test]
    fn meta_round_trips_with_zero_request_rows() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let key = MetaKey::SolverPosteriorV1;
        assert_eq!(key.as_str(), "solver_posterior_v1");
        assert_eq!(store.read_meta_blocking(key), None);

        let (ack, ack_rx) = mpsc::sync_channel(1);
        assert!(store.upsert_meta_try(key, Some("v1".into()), 7, Some(ack)));
        assert_eq!(ack_rx.recv().unwrap(), Ok(7));
        assert_eq!(store.read_meta_blocking(key).as_deref(), Some("v1"));

        assert_eq!(store.upsert_meta_blocking(key, Some("v2".into()), 8), Ok(8));
        assert_eq!(store.read_meta_blocking(key).as_deref(), Some("v2"));
        assert_eq!(store.upsert_meta_blocking(key, None, 9), Ok(9));
        assert_eq!(store.read_meta_blocking(key), None);
        store.shutdown_checked().unwrap();
    }

    #[test]
    fn meta_tombstone_is_ordered_within_one_batch() {
        let conn = open_and_init_db(None).unwrap();
        let (m1, a1) = upsert_msg(Some("v1"), 1);
        let (m2, a2) = upsert_msg(None, 2);
        let (read, read_rx) = mpsc::sync_channel(1);
        let read_msg = DbMsg::ReadMeta {
            key: MetaKey::SolverPosteriorV1,
            reply: read,
        };
        run_queued_actor(conn, vec![m1, m2, read_msg], false).unwrap();
        assert_eq!(read_rx.recv().unwrap(), None);
        assert_eq!(a1.recv().unwrap(), Ok(1));
        assert_eq!(a2.recv().unwrap(), Ok(2));

        let conn = open_and_init_db(None).unwrap();
        let (m1, _a1) = upsert_msg(Some("v1"), 1);
        let (m2, _a2) = upsert_msg(None, 2);
        let (m3, _a3) = upsert_msg(Some("v3"), 3);
        let (read, read_rx) = mpsc::sync_channel(1);
        let read_msg = DbMsg::ReadMeta {
            key: MetaKey::SolverPosteriorV1,
            reply: read,
        };
        run_queued_actor(conn, vec![m1, m2, m3, read_msg], false).unwrap();
        assert_eq!(read_rx.recv().unwrap().as_deref(), Some("v3"));
    }

    #[test]
    fn meta_read_enforces_byte_limit_in_sql() {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("stats.db");
        let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
        let key = MetaKey::SolverPosteriorV1;
        let side = Connection::open(&db_path).unwrap();
        side.busy_timeout(Duration::from_secs(5)).unwrap();
        let put = |v: &str| {
            side.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
                params![key.as_str(), v],
            )
            .unwrap();
        };
        put(&"x".repeat(MAX_META_VALUE_BYTES));
        assert_eq!(
            store.read_meta_blocking(key).map(|v| v.len()),
            Some(MAX_META_VALUE_BYTES)
        );
        put(&"x".repeat(70_000));
        assert_eq!(store.read_meta_blocking(key), None);

        let oversized = "x".repeat(MAX_META_VALUE_BYTES + 1);
        assert!(!store.upsert_meta_try(key, Some(oversized.clone()), 1, None));
        assert_eq!(store.upsert_meta_blocking(key, Some(oversized), 1), Err(()));
        store.shutdown_checked().unwrap();
    }

    #[test]
    fn meta_acks_fail_when_closed_or_commit_fails() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let key = MetaKey::SolverPosteriorV1;
        store.shutdown_checked().unwrap();
        let (ack, ack_rx) = mpsc::sync_channel(1);
        assert!(!store.upsert_meta_try(key, Some("v".into()), 1, Some(ack)));
        assert!(ack_rx.try_recv().is_err());
        assert_eq!(store.upsert_meta_blocking(key, Some("v".into()), 2), Err(()));
        assert_eq!(store.read_meta_blocking(key), None);

        for shutting_down in [false, true] {
            let conn = open_and_init_db(None).unwrap();
            conn.execute_batch("PRAGMA query_only = ON").unwrap();
            let (m1, a1) = upsert_msg(Some("v1"), 1);
            let (m2, a2) = upsert_msg(None, 2);
            let (read, read_rx) = mpsc::sync_channel(1);
            let read_msg = DbMsg::ReadMeta { key, reply: read };
            let res = run_queued_actor(conn, vec![m1, m2, read_msg], shutting_down);
            assert_eq!(res.is_err(), shutting_down);
            assert_eq!(a1.recv().unwrap(), Err(()));
            assert_eq!(a2.recv().unwrap(), Err(()));
            let read = read_rx.recv();
            if shutting_down {
                assert!(read.is_err(), "draining actor must drop the read reply");
            } else {
                assert_eq!(read.unwrap(), None);
            }
        }
    }

    /// The pre-batching `by_swarm` (one members + one models query per swarm), kept as the oracle
    /// for the batched version.
    fn per_swarm_oracle(conn: &Connection, filter: &SqlFilter, rate: f64) -> Vec<Value> {
        let where_sql = filter.where_sql();
        let params_vec = filter.as_params();
        let sql = format!(
            "SELECT swarm, COUNT(DISTINCT member), COUNT(DISTINCT COALESCE(session_id, sticky_key)),
                {CORE_AGG_SQL}, MIN(ts_start), MAX(ts_end)
             FROM requests WHERE {where_sql} AND swarm IS NOT NULL
             GROUP BY swarm ORDER BY {TOP_TOKENS_ORDER_SQL}, COUNT(*) DESC LIMIT 100"
        );
        let swarms = query_vec(conn, &sql, &params_vec, "oracle", |row| {
            Ok((
                row.get::<_, String>(0)?,
                col_i64(row, 1)?,
                col_i64(row, 2)?,
                read_core_agg(row, 3)?,
                col_f64(row, 15)?,
                col_f64(row, 16)?,
            ))
        })
        .unwrap();
        let mut out = Vec::new();
        for (sw, members_cnt, sessions_cnt, agg, first_ts, last_ts) in swarms {
            let mut sw_params = params_vec.clone();
            sw_params.push(&sw);
            let models = query_vec(
                conn,
                &format!(
                    "SELECT DISTINCT model FROM requests
                     WHERE {where_sql} AND swarm = ? AND model IS NOT NULL
                     ORDER BY model ASC LIMIT {MAX_SWARM_MODELS_PER_ROW}"
                ),
                &sw_params,
                "oracle models",
                |row| row.get::<_, String>(0),
            )
            .unwrap();
            let members = query_vec(
                conn,
                &format!(
                    "SELECT member, {CORE_AGG_SQL}, MIN(ts_start), MAX(ts_end),
                        COUNT(DISTINCT COALESCE(session_id, sticky_key))
                     FROM requests WHERE {where_sql} AND swarm = ?
                     GROUP BY member ORDER BY {TOP_TOKENS_ORDER_SQL}, COUNT(*) DESC
                     LIMIT {MAX_SWARM_MEMBERS_PER_ROW}"
                ),
                &sw_params,
                "oracle members",
                |row| {
                    Ok(agg_row(
                        json!({
                            "member": row.get::<_, Option<String>>(0)?,
                            "sessions_count": col_i64(row, 15)?,
                        }),
                        &read_core_agg(row, 1)?,
                        rate,
                        json!({ "first_ts": col_f64(row, 13)?, "last_ts": col_f64(row, 14)? }),
                    ))
                },
            )
            .unwrap();
            out.push(agg_row(
                json!({
                    "swarm": sw,
                    "models": models,
                    "members_count": members_cnt,
                    "sessions_count": sessions_cnt,
                }),
                &agg,
                rate,
                json!({ "first_ts": first_ts, "last_ts": last_ts, "members": members }),
            ));
        }
        out
    }

    #[test]
    fn history_query_statements_are_bounded_and_swarm_rows_match_the_per_swarm_oracle() {
        let mut conn = open_and_init_db(None).unwrap();
        let now = 1_800_000_000.0;
        let mut rows = Vec::new();
        // 50 swarms; swarm 0 overflows both the member and the model caps. Distinct token counts
        // keep every ORDER BY free of ties.
        for i in 0..400u64 {
            let swarm = if i < 70 { 0 } else { 1 + i % 49 };
            let member = (i % 61 != 0).then(|| format!("m{}", if i < 70 { i } else { i % 5 }));
            let model = (i % 53 != 0).then(|| format!("model-{}", if i < 70 { i } else { i % 3 }));
            rows.push(sample_row(
                &format!("r{i}"),
                now - 10.0 - i as f64,
                model.as_deref(),
                Some(&format!("swarm,{swarm}")),
                member.as_deref(),
                Some(&format!("s{}", i % 17)),
                1000 + i * i,
                (i % 3 != 0).then_some(i),
                10 + i,
                (i % 2 == 0).then_some(0.01),
            ));
        }
        commit_write_batch(&mut conn, &rows, &[], &[], &[], &[], &Default::default()).unwrap();

        for model in [None, Some("model-1".to_string())] {
            let query = HistoryQuery {
                window: StatsWindow::D1,
                model,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                api_key_id: None, scoped_to_key: false, now,
            };
            HISTORY_STATEMENTS.with(|n| n.set(0));
            let report = execute_history_query(&conn, &query, 0.2, &GapTelemetry::default()).unwrap();
            let statements = HISTORY_STATEMENTS.with(|n| n.get());
            assert!(statements <= 25, "history query ran {statements} statements");

            let filter = SqlFilter::for_query(&query, Some(now - 86_400.0));
            assert_eq!(
                report["by_swarm"],
                Value::Array(per_swarm_oracle(&conn, &filter, 0.2))
            );
        }
    }

    #[test]
    fn history_reports_are_cached_until_a_write_or_three_seconds() {
        let store = StatsStore::open(None, 0.2).unwrap();
        let t0 = 1_800_000_000.0;
        let report = |now: f64, window: StatsWindow| {
            store
                .query_history_blocking(HistoryQuery {
                    window,
                    model: None,
                    model_missing: false,
                    swarm: None,
                    member: None,
                    member_missing: false,
                    session: None,
                    api_key_id: None, scoped_to_key: false, now,
                })
                .unwrap()
        };
        let row = |id: &str| {
            sample_row(id, t0 - 5.0, Some("m"), None, None, None, 10, None, 5, None)
        };

        store.record_request(row("a"));
        assert_eq!(report(t0, StatsWindow::D1)["summary"]["requests"], 1);
        assert_eq!(report(t0 + 2.0, StatsWindow::D1)["now"], t0);
        assert_eq!(report(t0 + 2.0, StatsWindow::D7)["now"], t0 + 2.0);
        assert_eq!(report(t0 + 3.0, StatsWindow::D1)["now"], t0 + 3.0);

        store.record_request(row("b"));
        let after_write = report(t0 + 3.5, StatsWindow::D1);
        assert_eq!(after_write["now"], t0 + 3.5);
        assert_eq!(after_write["summary"]["requests"], 2);
    }

    fn d1_query(now: f64, model: Option<String>) -> HistoryQuery {
        HistoryQuery {
            window: StatsWindow::D1,
            model,
            model_missing: false,
            swarm: None,
            member: None,
            member_missing: false,
            session: None,
            api_key_id: None, scoped_to_key: false, now,
        }
    }

    #[test]
    fn a_failed_power_only_write_invalidates_the_cached_report() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("stats.db");
        let store = StatsStore::open(Some(&path), 0.2).unwrap();
        let t0 = 1_800_000_000.0;
        let report = |now: f64| store.query_history_blocking(d1_query(now, None)).unwrap();
        let before = report(t0);
        assert_eq!(before["coverage"]["persistence_complete"], true);

        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER fail_power BEFORE INSERT ON power_minutes
                 BEGIN SELECT RAISE(ABORT, 'disk full'); END",
            )
            .unwrap();
        store.record_power_tick(
            t0,
            &[NodePowerSample { node: "studio1".to_string(), watts: 100.0, active: false }],
        );

        let after = report(t0 + 1.0);
        assert_eq!(after["coverage"]["write_errors"], 1);
        assert_eq!(after["coverage"]["persistence_complete"], false);
    }

    #[test]
    fn a_backfill_clears_cached_history() {
        let dir = TempDir::new().unwrap();
        let jsonl = dir.path().join("requests.jsonl");
        std::fs::write(&jsonl, "").unwrap();
        let store = StatsStore::open(None, 0.2).unwrap();
        let t0 = 1_800_000_000.0;
        let report = |now: f64| store.query_history_blocking(d1_query(now, None)).unwrap();
        assert_eq!(report(t0)["now"], t0);
        store.schedule_backfill(&jsonl);
        let after = report(t0 + 1.0);
        assert_eq!(after["now"], t0 + 1.0);
        assert_eq!(after["coverage"]["write_errors"], 0);
    }

    #[test]
    fn history_cache_recomputes_on_a_backward_clock_and_caps_its_entries() {
        let mut cache = HistoryCache::default();
        let mut computed = 0;
        let mut get = |cache: &mut HistoryCache, now: f64, model: usize| {
            let q = d1_query(now, Some(model.to_string()));
            cache
                .get_or_compute(&q, 0, || {
                    computed += 1;
                    Ok(json!(computed))
                })
                .unwrap()
        };
        assert_eq!(get(&mut cache, 100.0, 0), 1);
        assert_eq!(get(&mut cache, 101.0, 0), 1);
        assert_eq!(get(&mut cache, 99.0, 0), 2);

        for model in 1..=HISTORY_CACHE_MAX_ENTRIES {
            get(&mut cache, 99.0, model);
        }
        assert_eq!(cache.reports.len(), HISTORY_CACHE_MAX_ENTRIES);
        // The entry past the cap was served but never stored.
        let uncached = get(&mut cache, 99.0, HISTORY_CACHE_MAX_ENTRIES);
        assert_ne!(get(&mut cache, 99.0, HISTORY_CACHE_MAX_ENTRIES), uncached);
    }

    #[test]
    fn traffic_flow_aggregates_clients_routes_servers_models_and_key_scope() {
        let store = StatsStore::open(None, 0.15).unwrap();
        let now = 1_800_000_000.0;

        // 1. Loopback su traffic with two omp versions collapses to client="omp", route="mega"
        let mut r1 = sample_row("f1", now - 60.0, Some("ds4.1"), Some("mega"), Some("w1"), Some("s1"), 1000, Some(800), 200, None);
        r1.client = Some("127.0.0.1".to_string());
        r1.ua = Some("omp/19.8.15".to_string());
        r1.group_name = Some("S1".to_string());

        let mut r2 = sample_row("f2", now - 50.0, Some("ds4.1"), Some("mega"), Some("w2"), Some("s2"), 500, Some(300), 100, None);
        r2.client = Some("::1".to_string());
        r2.ua = Some("omp/19.9.0".to_string());
        r2.group_name = Some("S1".to_string());

        // 2. Named client API key with no swarm uses UA as route and sidecar M2
        let mut r3 = sample_row("f3", now - 40.0, Some("Qwen4-35B"), None, None, None, 2000, Some(500), 400, None);
        r3.api_key_id = Some("k_stella".to_string());
        r3.client = Some("10.0.0.25".to_string());
        r3.ua = Some("Python-httpx/0.27".to_string());
        r3.group_name = Some("M2".to_string());

        // 3. Remote LAN su client with unrouted error
        let mut r4 = sample_row("f4", now - 30.0, Some("ds4.1"), None, None, None, 0, None, 0, None);
        r4.client = Some("10.0.0.99".to_string());
        r4.ua = Some("curl/8.14.1".to_string());
        r4.group_name = None;
        r4.is_error = true;

        for r in [r1, r2, r3, r4] {
            store.record_request(r);
        }

        let report = store.query_history_blocking(d1_query(now, None)).unwrap();
        let tf = &report["traffic_flow"];
        assert_eq!(tf["total_requests"], 4);
        assert_eq!(tf["total_errors"], 1);
        assert_eq!(tf["total_tokens"], 4200);
        let paths = tf["paths"].as_array().unwrap();
        assert_eq!(paths.len(), 3);

        let omp_path = paths.iter().find(|p| p["client"] == "omp").unwrap();
        assert_eq!(omp_path["client_kind"], "ua");
        assert_eq!(omp_path["route"], "mega");
        assert_eq!(omp_path["route_kind"], "swarm");
        assert_eq!(omp_path["server"], "S1");
        assert_eq!(omp_path["server_kind"], "primary");
        assert_eq!(omp_path["model"], "ds4.1");
        assert_eq!(omp_path["requests"], 2);
        assert_eq!(omp_path["tokens"], 1800);
        assert_eq!(omp_path["cached_tokens"], 1100);

        let key_path = paths.iter().find(|p| p["client_kind"] == "key").unwrap();
        assert_eq!(key_path["api_key_id"], "k_stella");
        assert_eq!(key_path["route"], "python");
        assert_eq!(key_path["server"], "M2");
        assert_eq!(key_path["server_kind"], "sidecar");
        assert_eq!(key_path["tokens"], 2400);

        let err_path = paths.iter().find(|p| p["server_kind"] == "unrouted").unwrap();
        assert_eq!(err_path["client"], "10.0.0.99");
        assert_eq!(err_path["client_kind"], "ip");
        assert_eq!(err_path["route"], "curl");
        assert_eq!(err_path["server"], "(no backend)");
        assert_eq!(err_path["errors"], 1);

        // Scoped key query isolates strictly to k_stella and breaks down by IP/UA rather than leaking key ids.
        let mut scoped_q = d1_query(now, None);
        scoped_q.api_key_id = Some("k_stella".to_string());
        scoped_q.scoped_to_key = true;
        let scoped = store.query_history_blocking(scoped_q).unwrap();
        let scoped_paths = scoped["traffic_flow"]["paths"].as_array().unwrap();
        assert_eq!(scoped["traffic_flow"]["total_requests"], 1);
        assert_eq!(scoped_paths.len(), 1);
        assert_eq!(scoped_paths[0]["client"], "10.0.0.25");
        assert_eq!(scoped_paths[0]["client_kind"], "ip");
        assert_eq!(scoped_paths[0]["api_key_id"], Value::Null);
    }
}
