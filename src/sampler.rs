//! 1 Hz backend /metrics.json sampler, live-gauge Rates, 5m windows, and raw watchdog progress (owned by V2-U4).

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use crate::util::join_all;
use http::{Request, header};
use http_body_util::{BodyExt, Empty, Limited};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::net::TcpStream;

use crate::types::{BackendSpec, NodeMetrics, RawProgressCounters, SamplerApi, unix_now_s};

/// Live-rate sliding window duration in seconds (matches `pixoticker/board/agent.py`).
pub const WINDOW_S: f64 = 8.0;

/// Rolling 5-minute window duration in seconds for TTFT quantiles and cache hit rate.
pub const WINDOW_5M_S: f64 = 300.0;

const MAX_METRICS_BODY_BYTES: usize = 16 * 1024 * 1024;
const MODELS_REFRESH_S: f64 = 60.0;

const TTFT_HIST_KEYS: &[&str] = &[
    "time_to_first_token_ms",
    "ttft_ms",
    "time_to_first_token_seconds",
    "ttft_seconds",
];

/// Clock function type for deterministic unit testing.
type ClockFn = Arc<dyn Fn() -> f64 + Send + Sync>;

/// Fetcher function type for deterministic unit testing.
type FetchFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = (bool, Option<Value>, String)> + Send + 'a>,
>;
type FetcherFn = Arc<dyn for<'a> Fn(&'a BackendSpec, Option<&'a str>) -> FetchFuture<'a> + Send + Sync>;
type PropsFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Option<Value>> + Send + 'a>>;
type PropsFetcherFn =
    Arc<dyn for<'a> Fn(&'a BackendSpec, Option<&'a str>) -> PropsFuture<'a> + Send + Sync>;

fn clean_model_name(raw: Option<&str>) -> Option<String> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let cleaned: String = s.chars().filter(|c| !c.is_control()).take(128).collect();
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

fn extract_model_from_models_json(val: &Value) -> Option<String> {
    let data = val.get("data").and_then(Value::as_array)?;
    let mut first_id: Option<String> = None;
    for item in data {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let Some(id) = clean_model_name(obj.get("id").and_then(Value::as_str)) else {
            continue;
        };
        let is_loaded = obj.get("loaded").and_then(Value::as_bool) == Some(true)
            || obj
                .get("state")
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("ready"));
        if is_loaded {
            return Some(id);
        }
        if first_id.is_none() {
            first_id = Some(id);
        }
    }
    first_id
}

fn extract_model_from_props_json(val: &Value) -> Option<String> {
    let obj = val.as_object()?;
    clean_model_name(
        obj.get("default_generation_settings")
            .and_then(Value::as_object)
            .and_then(|d| d.get("model"))
            .and_then(Value::as_str)
            .or_else(|| obj.get("model_alias").and_then(Value::as_str))
            .or_else(|| obj.get("model").and_then(Value::as_str)),
    )
}

#[inline]
fn json_num(val: Option<&Value>) -> Option<f64> {
    match val {
        Some(Value::Number(n)) => n.as_f64().filter(|f| f.is_finite()),
        _ => None,
    }
}

#[inline]
fn json_int_or_zero(val: Option<&Value>) -> i64 {
    match json_num(val) {
        Some(f) => {
            let t = f.trunc();
            if t >= i64::MIN as f64 && t <= i64::MAX as f64 {
                t as i64
            } else {
                0
            }
        }
        None => 0,
    }
}

#[inline]
fn json_opt_i64(val: Option<&Value>) -> Option<i64> {
    json_num(val).and_then(|f| {
        let t = f.trunc();
        if t >= i64::MIN as f64 && t <= i64::MAX as f64 {
            Some(t as i64)
        } else {
            None
        }
    })
}

#[inline]
fn round_to(val: f64, factor: f64) -> f64 {
    let r = (val * factor).round() / factor;
    if r == 0.0 { 0.0 } else { r }
}

#[inline]
fn round1(val: f64) -> f64 {
    round_to(val, 10.0)
}

#[inline]
fn round2(val: f64) -> f64 {
    round_to(val, 100.0)
}

#[inline]
fn round3(val: f64) -> f64 {
    round_to(val, 1000.0)
}

#[inline]
fn round4(val: f64) -> f64 {
    round_to(val, 10000.0)
}

#[inline]
fn obj_num(obj: Option<&Map<String, Value>>, key: &str) -> Option<f64> {
    obj.and_then(|m| json_num(m.get(key)))
}

#[inline]
fn hist_sum(histograms: Option<&Map<String, Value>>, key: &str) -> Option<f64> {
    histograms
        .and_then(|h| h.get(key))
        .and_then(Value::as_object)
        .and_then(|o| json_num(o.get("sum")))
}

#[inline]
fn hist_count(histograms: Option<&Map<String, Value>>, key: &str) -> Option<f64> {
    histograms
        .and_then(|h| h.get(key))
        .and_then(Value::as_object)
        .and_then(|o| json_num(o.get("count")))
}

/// Ordered `f64` wrapper for histogram bucket `le` boundaries (never NaN; supports `+Inf`).
#[derive(Debug, Clone, Copy)]
struct BucketLe(f64);

impl PartialEq for BucketLe {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for BucketLe {}

impl PartialOrd for BucketLe {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for BucketLe {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

fn parse_le(raw: &Value, scale_ms: f64) -> Option<f64> {
    match raw {
        Value::Null => Some(f64::INFINITY),
        Value::String(s) => {
            let trimmed = s.trim().to_ascii_lowercase();
            if matches!(trimmed.as_str(), "+inf" | "inf" | "infinity") {
                return Some(f64::INFINITY);
            }
            let f: f64 = trimmed.parse().ok()?;
            if f.is_infinite() && f.is_sign_positive() {
                Some(f64::INFINITY)
            } else if f.is_finite() {
                Some(f * scale_ms)
            } else {
                None
            }
        }
        Value::Number(n) => {
            let f = n.as_f64()?;
            if f.is_infinite() && f.is_sign_positive() {
                Some(f64::INFINITY)
            } else if f.is_finite() {
                Some(f * scale_ms)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn parse_ttft_histogram(
    histograms: Option<&Map<String, Value>>,
) -> (Option<BTreeMap<BucketLe, f64>>, Option<f64>, Option<f64>) {
    let Some(hist_map) = histograms else {
        return (None, None, None);
    };

    for &key in TTFT_HIST_KEYS {
        let Some(h) = hist_map.get(key).and_then(Value::as_object) else {
            continue;
        };
        let scale_ms = if key.ends_with("_seconds") { 1000.0 } else { 1.0 };
        let mut buckets: BTreeMap<BucketLe, f64> = BTreeMap::new();

        match h.get("buckets") {
            Some(Value::Object(raw_buckets)) => {
                for (k, v) in raw_buckets {
                    let le = parse_le(&Value::String(k.clone()), scale_ms);
                    let cnt = json_num(Some(v));
                    if let (Some(le_v), Some(cnt_v)) = (le, cnt) {
                        buckets.insert(BucketLe(le_v), cnt_v);
                    }
                }
            }
            Some(Value::Array(raw_buckets)) => {
                for item in raw_buckets {
                    let (le, cnt) = match item {
                        Value::Object(obj) => (
                            obj.get("le").and_then(|v| parse_le(v, scale_ms)),
                            json_num(obj.get("count")),
                        ),
                        Value::Array(pair) if pair.len() >= 2 => (
                            parse_le(&pair[0], scale_ms),
                            json_num(Some(&pair[1])),
                        ),
                        _ => (None, None),
                    };
                    if let (Some(le_v), Some(cnt_v)) = (le, cnt) {
                        buckets.insert(BucketLe(le_v), cnt_v);
                    }
                }
            }
            _ => {}
        }

        let mut count = json_num(h.get("count"));
        let hsum = json_num(h.get("sum"));

        if count.is_none() {
            count = buckets.get(&BucketLe(f64::INFINITY)).copied();
        }
        if !buckets.is_empty() && !buckets.contains_key(&BucketLe(f64::INFINITY)) {
            if let Some(c) = count {
                buckets.insert(BucketLe(f64::INFINITY), c);
            }
        }
        if buckets.is_empty() && count.is_none() && hsum.is_none() {
            continue;
        }
        let buckets_opt = if buckets.is_empty() { None } else { Some(buckets) };
        return (buckets_opt, count, hsum);
    }

    (None, None, None)
}

fn histogram_quantile(
    base_buckets: Option<&BTreeMap<BucketLe, f64>>,
    cur_buckets: Option<&BTreeMap<BucketLe, f64>>,
    base_count: Option<f64>,
    cur_count: Option<f64>,
    q: f64,
) -> Option<f64> {
    let (Some(base_b), Some(cur_b)) = (base_buckets, cur_buckets) else {
        return None;
    };
    if base_b.is_empty() || cur_b.is_empty() {
        return None;
    }

    let mut deltas: Vec<(f64, f64)> = Vec::with_capacity(cur_b.len());
    for (&le, &cur_v) in cur_b {
        let base_v = base_b.get(&le).copied().unwrap_or(0.0);
        deltas.push((le.0, (cur_v - base_v).max(0.0)));
    }
    if deltas.is_empty() {
        return None;
    }

    let inf_key = BucketLe(f64::INFINITY);
    let total = if let (Some(&cur_inf), Some(&base_inf)) = (cur_b.get(&inf_key), base_b.get(&inf_key)) {
        (cur_inf - base_inf).max(0.0)
    } else if let (Some(cc), Some(bc)) = (cur_count, base_count) {
        (cc - bc).max(0.0)
    } else {
        deltas
            .iter()
            .map(|&(_, c)| c)
            .fold(0.0_f64, f64::max)
    };
    if total <= 0.0 {
        return None;
    }

    let target = q * total;
    let mut prev_le = 0.0;
    let mut prev_c = 0.0;
    for (le, c) in deltas {
        if c >= target {
            if le.is_infinite() {
                return if prev_le > 0.0 || prev_c > 0.0 {
                    Some(round2(prev_le))
                } else {
                    None
                };
            }
            let bucket_count = c - prev_c;
            if bucket_count <= 0.0 {
                return Some(round2(le));
            }
            let frac = (target - prev_c) / bucket_count;
            return Some(round2(prev_le + (le - prev_le) * frac));
        }
        if !le.is_infinite() {
            prev_le = le;
        }
        prev_c = c;
    }
    if prev_le > 0.0 {
        Some(round2(prev_le))
    } else {
        None
    }
}

/// Output of [`Rates::update`], matching `mlx_router/sampler.py` `Rates.update()`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RateSample {
    pub dec: Option<f64>,
    pub pre: Option<f64>,
    pub dec_last: Option<f64>,
    pub pre_last: Option<f64>,
    pub dec_last_age: Option<f64>,
    pub pre_last_age: Option<f64>,
    pub running: Option<i64>,
    pub serving: bool,
}

#[derive(Debug, Clone)]
struct RatePoint {
    t: f64,
    start: Option<f64>,
    gen: f64,
    pl: f64,
    gen_total: f64,
    pre_total: f64,
    dec_s: f64,
    pre_s: f64,
}

/// Token rates from successive `/metrics.json` reads.
///
/// Exact port of `mlx_router/sampler.py` / `pixoticker/board/agent.py` `Rates`.
#[derive(Debug, Clone, Default)]
pub struct Rates {
    prev: Option<RatePoint>,
    window: Vec<RatePoint>,
    last_dec: Option<f64>,
    last_pre: Option<f64>,
    dec_at: Option<f64>,
    pre_at: Option<f64>,
}

impl Rates {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&mut self, metrics: Option<&Value>, now: f64) -> RateSample {
        let Some(m) = metrics else {
            self.prev = None;
            self.window.clear();
            let (dec_last, pre_last, dec_last_age, pre_last_age) = self.last_fields(now);
            return RateSample {
                dec: None,
                pre: None,
                dec_last,
                pre_last,
                dec_last_age,
                pre_last_age,
                running: None,
                serving: false,
            };
        };

        let g = m.get("gauges").and_then(Value::as_object);
        let c = m.get("counters").and_then(Value::as_object);
        let h = m.get("histograms").and_then(Value::as_object);

        let cur = RatePoint {
            t: now,
            start: obj_num(g, "process_start_time_seconds"),
            gen: obj_num(g, "generation_tokens_live").unwrap_or(0.0),
            pl: obj_num(g, "prefill_tokens_live").unwrap_or(0.0),
            gen_total: obj_num(c, "generation_tokens_total").unwrap_or(0.0),
            pre_total: obj_num(c, "prefill_tokens_total").unwrap_or(0.0),
            dec_s: hist_sum(h, "decode_time_seconds").unwrap_or(0.0),
            pre_s: hist_sum(h, "prefill_time_seconds").unwrap_or(0.0),
        };

        let mut prev = self.prev.replace(cur.clone());
        if let Some(ref p) = prev {
            if p.start != cur.start {
                prev = None;
                self.window.clear();
            }
        }

        let req_running = obj_num(g, "requests_running").unwrap_or(0.0);
        let req_prefilling_opt = obj_num(g, "requests_prefilling");
        let req_prefilling = req_prefilling_opt.unwrap_or(0.0);
        let active = req_running + req_prefilling;

        if active != 0.0 {
            self.window.push(cur.clone());
            self.window.retain(|s| now - s.t <= WINDOW_S);
        } else {
            self.window.clear();
        }

        if let Some(ref p) = prev {
            if let Some(dec) = Self::average(cur.gen_total - p.gen_total, cur.dec_s - p.dec_s) {
                if dec != 0.0 {
                    self.last_dec = Some(dec);
                    self.dec_at = Some(now);
                }
            }
            if let Some(pre) = Self::average(cur.pre_total - p.pre_total, cur.pre_s - p.pre_s) {
                if pre != 0.0 {
                    self.last_pre = Some(pre);
                    self.pre_at = Some(now);
                }
            }
        }

        let pre = if req_prefilling_opt == Some(0.0) {
            0.0
        } else {
            self.rate(|s| s.pl)
        };
        let dec = self.rate(|s| s.gen);
        let (dec_last, pre_last, dec_last_age, pre_last_age) = self.last_fields(now);

        RateSample {
            dec: Some(dec),
            pre: Some(pre),
            dec_last,
            pre_last,
            dec_last_age,
            pre_last_age,
            running: json_opt_i64(g.and_then(|o| o.get("requests_running"))),
            serving: true,
        }
    }

    fn last_fields(&self, now: f64) -> (Option<f64>, Option<f64>, Option<f64>, Option<f64>) {
        let age = |at: Option<f64>| at.map(|t| round1((now - t).max(0.0)));
        (self.last_dec, self.last_pre, age(self.dec_at), age(self.pre_at))
    }

    fn rate(&self, field: fn(&RatePoint) -> f64) -> f64 {
        let w = &self.window;
        if w.len() <= 1 {
            return 0.0;
        }
        let span = w[w.len() - 1].t - w[0].t;
        if span <= 0.0 {
            return 0.0;
        }
        let grown: f64 = w
            .windows(2)
            .map(|pair| (field(&pair[1]) - field(&pair[0])).max(0.0))
            .sum();
        round1(grown / span)
    }

    fn average(dn: f64, dt: f64) -> Option<f64> {
        if dt > 0.0 && dn > 0.0 {
            Some(round1(dn / dt))
        } else {
            None
        }
    }
}

#[derive(Debug, Clone)]
struct CumulativeSnapshot {
    start: Option<f64>,
    counters: BTreeMap<String, f64>,
    dec_s: Option<f64>,
    dec_c: Option<f64>,
    pre_s: Option<f64>,
    pre_c: Option<f64>,
    ttft_buckets: Option<BTreeMap<BucketLe, f64>>,
    ttft_count: Option<f64>,
    ttft_sum: Option<f64>,
}

#[derive(Debug, Clone)]
struct Window5mSample {
    t: f64,
    requests: Option<f64>,
    hits: Option<f64>,
    queries: Option<f64>,
    ttft_buckets: Option<BTreeMap<BucketLe, f64>>,
    ttft_count: Option<f64>,
}

#[derive(Debug, Clone, Default)]
struct Window5mSummary {
    ttft_p50_ms: Option<f64>,
    ttft_p90_ms: Option<f64>,
    cache_hit_rate: Option<f64>,
    requests: u64,
}

#[derive(Debug, Clone, Default)]
struct LatestMetrics {
    decode_tps: Option<f64>,
    prefill_tps: Option<f64>,
    running: i64,
    waiting: i64,
    prefilling: i64,
    prefill_tokens_live: Option<i64>,
    prefill_tokens_expected: Option<i64>,
    prefill_last: Option<f64>,
    prefill_last_age: Option<f64>,
    memory_gb: Option<f64>,
    gpu_pct: Option<f64>,
    ttft_p50_ms: Option<f64>,
    ttft_p90_ms: Option<f64>,
    cache_hit_rate: Option<f64>,
}

#[derive(Debug, Clone)]
struct SeriesRing {
    cap: usize,
    t: VecDeque<f64>,
    decode_tps: VecDeque<Option<f64>>,
    prefill_tps: VecDeque<Option<f64>>,
    running: VecDeque<i64>,
    waiting: VecDeque<i64>,
    memory_gb: VecDeque<Option<f64>>,
    gpu_pct: VecDeque<Option<f64>>,
}

impl SeriesRing {
    fn new(cap: usize) -> Self {
        let cap = cap.max(1);
        Self {
            cap,
            t: VecDeque::with_capacity(cap),
            decode_tps: VecDeque::with_capacity(cap),
            prefill_tps: VecDeque::with_capacity(cap),
            running: VecDeque::with_capacity(cap),
            waiting: VecDeque::with_capacity(cap),
            memory_gb: VecDeque::with_capacity(cap),
            gpu_pct: VecDeque::with_capacity(cap),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push(
        &mut self,
        now: f64,
        decode_tps: Option<f64>,
        prefill_tps: Option<f64>,
        running: i64,
        waiting: i64,
        memory_gb: Option<f64>,
        gpu_pct: Option<f64>,
    ) {
        if self.t.len() >= self.cap {
            self.t.pop_front();
            self.decode_tps.pop_front();
            self.prefill_tps.pop_front();
            self.running.pop_front();
            self.waiting.pop_front();
            self.memory_gb.pop_front();
            self.gpu_pct.pop_front();
        }
        self.t.push_back(now);
        self.decode_tps.push_back(decode_tps);
        self.prefill_tps.push_back(prefill_tps);
        self.running.push_back(running);
        self.waiting.push_back(waiting);
        self.memory_gb.push_back(memory_gb);
        self.gpu_pct.push_back(gpu_pct);
    }

    fn to_json(&self) -> Value {
        json!({
            "t": self.t,
            "decode_tps": self.decode_tps,
            "prefill_tps": self.prefill_tps,
            "running": self.running,
            "waiting": self.waiting,
            "memory_gb": self.memory_gb,
            "gpu_pct": self.gpu_pct,
        })
    }
}

fn clean_session_id(val: Option<&Value>) -> Option<String> {
    match val? {
        Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                None
            } else {
                Some(t.chars().filter(|c| !c.is_control()).take(64).collect())
            }
        }
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn positive_i64(val: Option<&Value>) -> Option<i64> {
    let n = json_num(val)?;
    if n.is_finite() && n > 0.0 {
        Some(n.round() as i64)
    } else {
        None
    }
}

fn non_neg_f64(val: Option<&Value>) -> Option<f64> {
    let n = json_num(val)?;
    if n.is_finite() && n >= 0.0 {
        Some(n)
    } else {
        None
    }
}

fn extract_session_memory_bytes(sobj: &serde_json::Map<String, Value>) -> Option<u64> {
    if let Some(b) = non_neg_f64(
        sobj.get("memory_bytes")
            .or_else(|| sobj.get("state_bytes"))
            .or_else(|| sobj.get("kv_bytes"))
            .or_else(|| sobj.get("kv_cache_bytes")),
    ) {
        return Some(b.round() as u64);
    }
    if let Some(mb) = non_neg_f64(
        sobj.get("memory_mib")
            .or_else(|| sobj.get("memory_mb"))
            .or_else(|| sobj.get("kv_mib"))
            .or_else(|| sobj.get("kv_mb"))
            .or_else(|| sobj.get("kv_cache_mb")),
    ) {
        return Some((mb * 1024.0 * 1024.0).round() as u64);
    }
    None
}

#[derive(Debug, Clone, Serialize)]
struct SessionSummary {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    router_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    phase: String,
    context_tokens: i64,
    cached_tokens: i64,
    generated_tokens: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_context: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_tokens: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    elapsed_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    speed_tps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    memory_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prefill_done: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prefill_total: Option<i64>,
    client: String,
}

#[derive(Debug)]
struct BackendState {
    name: String,
    at: String,
    box_name: String,
    mem_total_gb: Option<f64>,
    chip: Option<String>,
    cpu_cores: Option<u32>,
    gpu_cores: Option<u32>,
    model: Option<String>,
    max_context: Option<i64>,
    props_fetched: bool,
    models_fetched_at: Option<f64>,
    rates: Rates,
    ok: bool,
    note: String,
    fetched_at: Option<f64>,
    latest: LatestMetrics,
    series: SeriesRing,
    win_samples: VecDeque<Window5mSample>,
    prev_cumulative: Option<CumulativeSnapshot>,
    window_5m: Window5mSummary,
    sessions: Vec<SessionSummary>,
    last_nm_mem_gb: Option<f64>,
    last_nm_gpu_pct: Option<f64>,
    last_nm_busy: bool,
    last_rates_dec: Option<f64>,
    last_rates_pre: Option<f64>,
    raw_progress: Option<RawProgressCounters>,
}

impl BackendState {
    fn new(spec: &BackendSpec, history: usize) -> Self {
        Self {
            name: spec.name.clone(),
            at: spec.addr(),
            box_name: spec.box_name.clone(),
            mem_total_gb: spec.mem_total_gb.filter(|v| v.is_finite()),
            chip: spec.chip.clone(),
            cpu_cores: spec.cpu_cores,
            gpu_cores: spec.gpu_cores,
            model: None,
            max_context: None,
            props_fetched: false,
            models_fetched_at: None,
            rates: Rates::new(),
            ok: false,
            note: String::new(),
            fetched_at: None,
            latest: LatestMetrics::default(),
            series: SeriesRing::new(history),
            win_samples: VecDeque::new(),
            prev_cumulative: None,
            window_5m: Window5mSummary::default(),
            sessions: Vec::new(),
            last_nm_mem_gb: None,
            last_nm_gpu_pct: None,
            last_nm_busy: false,
            last_rates_dec: None,
            last_rates_pre: None,
            raw_progress: None,
        }
    }

    fn check_restart_and_update_5m(&mut self, m: &Value, now: f64) {
        let g = m.get("gauges").and_then(Value::as_object);
        let c = m.get("counters").and_then(Value::as_object);
        let h = m.get("histograms").and_then(Value::as_object);

        let start_time = obj_num(g, "process_start_time_seconds");
        let mut counters_num = BTreeMap::new();
        if let Some(cmap) = c {
            for (k, v) in cmap {
                if let Some(nv) = json_num(Some(v)) {
                    counters_num.insert(k.clone(), nv);
                }
            }
        }

        let (ttft_buckets, ttft_count, ttft_sum) = parse_ttft_histogram(h);

        let cur_cum = CumulativeSnapshot {
            start: start_time,
            counters: counters_num.clone(),
            dec_s: hist_sum(h, "decode_time_seconds"),
            dec_c: hist_count(h, "decode_time_seconds"),
            pre_s: hist_sum(h, "prefill_time_seconds"),
            pre_c: hist_count(h, "prefill_time_seconds"),
            ttft_buckets: ttft_buckets.clone(),
            ttft_count,
            ttft_sum,
        };

        let mut restarted = false;
        if let Some(ref prev) = self.prev_cumulative {
            if prev.start != cur_cum.start {
                restarted = true;
            } else {
                for (k, &v) in &counters_num {
                    if let Some(&pv) = prev.counters.get(k) {
                        if v < pv {
                            restarted = true;
                            break;
                        }
                    }
                }
                if !restarted {
                    let scalar_pairs = [
                        (prev.dec_s, cur_cum.dec_s),
                        (prev.dec_c, cur_cum.dec_c),
                        (prev.pre_s, cur_cum.pre_s),
                        (prev.pre_c, cur_cum.pre_c),
                        (prev.ttft_count, cur_cum.ttft_count),
                        (prev.ttft_sum, cur_cum.ttft_sum),
                    ];
                    for (pv_opt, cv_opt) in scalar_pairs {
                        if let (Some(pv), Some(cv)) = (pv_opt, cv_opt) {
                            if cv < pv {
                                restarted = true;
                                break;
                            }
                        }
                    }
                }
                if !restarted {
                    if let (Some(prev_b), Some(cur_b)) =
                        (&prev.ttft_buckets, &cur_cum.ttft_buckets)
                    {
                        for (le, &cv) in cur_b {
                            if let Some(&pv) = prev_b.get(le) {
                                if cv < pv {
                                    restarted = true;
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }

        self.prev_cumulative = Some(cur_cum);
        if restarted {
            self.win_samples.clear();
            self.props_fetched = false;
            self.models_fetched_at = None;
            self.model = None;
        }

        let req_total = counters_num.get("requests_total").copied().or(ttft_count);
        let sample = Window5mSample {
            t: now,
            requests: req_total,
            hits: counters_num.get("prefix_cache_hits_total").copied(),
            queries: counters_num.get("prefix_cache_queries_total").copied(),
            ttft_buckets,
            ttft_count,
        };
        self.win_samples.push_back(sample);
        while self
            .win_samples
            .front()
            .is_some_and(|s| now - s.t > WINDOW_5M_S)
        {
            self.win_samples.pop_front();
        }

        if self.win_samples.len() < 2 {
            self.window_5m = Window5mSummary::default();
            return;
        }

        let base = &self.win_samples[0];
        let cur = &self.win_samples[self.win_samples.len() - 1];

        let requests = match (cur.requests, base.requests) {
            (Some(cr), Some(br)) => {
                let d = (cr - br).max(0.0).trunc();
                if d <= u64::MAX as f64 { d as u64 } else { u64::MAX }
            }
            _ => 0,
        };

        let cache_hit_rate = match (cur.hits, base.hits, cur.queries, base.queries) {
            (Some(ch), Some(bh), Some(cq), Some(bq)) => {
                let dq = cq - bq;
                let dh = ch - bh;
                if dq > 0.0 {
                    Some(round4((dh / dq).clamp(0.0, 1.0)))
                } else {
                    None
                }
            }
            _ => None,
        };

        let p50 = histogram_quantile(
            base.ttft_buckets.as_ref(),
            cur.ttft_buckets.as_ref(),
            base.ttft_count,
            cur.ttft_count,
            0.50,
        );
        let p90 = histogram_quantile(
            base.ttft_buckets.as_ref(),
            cur.ttft_buckets.as_ref(),
            base.ttft_count,
            cur.ttft_count,
            0.90,
        );

        self.window_5m = Window5mSummary {
            ttft_p50_ms: p50,
            ttft_p90_ms: p90,
            cache_hit_rate,
            requests,
        };
    }

    fn has_missing_hardware(&self) -> bool {
        self.mem_total_gb.is_none()
            || self.chip.is_none()
            || self.cpu_cores.is_none()
            || self.gpu_cores.is_none()
    }

    fn merge_hardware(&mut self, hw: &crate::hw::HardwareInfo) {
        if self.mem_total_gb.is_none() {
            if let Some(gb) = hw.mem_total_gb.filter(|v| v.is_finite() && *v > 0.0) {
                self.mem_total_gb = Some(gb);
            }
        }
        if self.chip.is_none() {
            if let Some(ref c) = hw.chip {
                self.chip = Some(c.clone());
            }
        }
        if self.cpu_cores.is_none() {
            if let Some(c) = hw.cpu_cores.filter(|&n| n > 0) {
                self.cpu_cores = Some(c);
            }
        }
        if self.gpu_cores.is_none() {
            if let Some(g) = hw.gpu_cores.filter(|&n| n > 0) {
                self.gpu_cores = Some(g);
            }
        }
    }

    fn apply_success(&mut self, m: &Value, now: f64) {
        let was_ok = self.ok;
        let g = m.get("gauges").and_then(Value::as_object);
        let c = m.get("counters").and_then(Value::as_object);
        let rates_res = self.rates.update(Some(m), now);
        self.check_restart_and_update_5m(m, now);
        if !was_ok {
            self.props_fetched = false;
            self.models_fetched_at = None;
        }
        let metrics_hw = crate::hw::extract_hardware_from_json(m);
        self.merge_hardware(&metrics_hw);

        let running = json_int_or_zero(g.and_then(|o| o.get("requests_running")));
        let waiting = json_int_or_zero(g.and_then(|o| o.get("requests_waiting")));
        let prefilling = json_int_or_zero(g.and_then(|o| o.get("requests_prefilling")));

        let raw_mem_gb = obj_num(g, "memory_gb")
            .or_else(|| obj_num(g, "memory_mb").map(|mb| mb / 1024.0));
        let mem_gb_snapshot = raw_mem_gb.map(round3);
        let gpu_pct = obj_num(g, "gpu_utilization_pct");

        self.ok = true;
        self.note.clear();
        self.fetched_at = Some(now);
        self.last_rates_dec = rates_res.dec;
        self.last_rates_pre = rates_res.pre;
        self.last_nm_mem_gb = raw_mem_gb;
        self.last_nm_gpu_pct = gpu_pct;
        self.last_nm_busy = running > 0 || prefilling > 0;

        let running_u64 = running.max(0) as u64;
        let waiting_u64 = waiting.max(0) as u64;
        let prefilling_u64 = prefilling.max(0) as u64;
        let gen_total = json_int_or_zero(c.and_then(|o| o.get("generation_tokens_total"))).max(0) as u64;
        let pre_total = json_int_or_zero(c.and_then(|o| o.get("prefill_tokens_total"))).max(0) as u64;
        let gen_live = json_int_or_zero(g.and_then(|o| o.get("generation_tokens_live"))).max(0) as u64;
        let pre_live = json_int_or_zero(g.and_then(|o| o.get("prefill_tokens_live"))).max(0) as u64;

        self.raw_progress = Some(RawProgressCounters {
            fetched_at: now,
            inflight: running_u64.saturating_add(waiting_u64),
            prefilling: prefilling_u64,
            progress_sum: gen_total
                .saturating_add(pre_total)
                .saturating_add(gen_live)
                .saturating_add(pre_live),
        });

        let pre_live_opt = non_neg_f64(g.and_then(|o| o.get("prefill_tokens_live"))).map(|v| v.round() as i64);
        let pre_expected_opt = non_neg_f64(g.and_then(|o| o.get("prefill_tokens_expected"))).map(|v| v.round() as i64);
        // Sub-second prefills complete between 1 Hz polls so gauges.requests_prefilling stays 0;
        // record the completed counter/histogram burst into series.prefill_tps on the tick it lands.
        let series_pre_tps = match rates_res.pre {
            Some(v) if v > 0.0 => Some(v),
            _ if rates_res.pre_last_age == Some(0.0)
                && rates_res.pre_last.is_some_and(|v| v > 0.0) =>
            {
                rates_res.pre_last
            }
            other => other,
        };

        self.latest = LatestMetrics {
            decode_tps: rates_res.dec,
            prefill_tps: rates_res.pre,
            running,
            waiting,
            prefilling,
            prefill_tokens_live: pre_live_opt,
            prefill_tokens_expected: pre_expected_opt,
            prefill_last: rates_res.pre_last,
            prefill_last_age: rates_res.pre_last_age,
            memory_gb: mem_gb_snapshot,
            gpu_pct,
            ttft_p50_ms: self.window_5m.ttft_p50_ms,
            ttft_p90_ms: self.window_5m.ttft_p90_ms,
            cache_hit_rate: self.window_5m.cache_hit_rate,
        };
        self.series.push(
            now,
            rates_res.dec,
            series_pre_tps,
            running,
            waiting,
            mem_gb_snapshot,
            gpu_pct,
        );

        let mut sessions = Vec::new();
        let mut live_model = clean_model_name(m.get("model").and_then(Value::as_str));
        let top_max_ctx = positive_i64(
            m.get("max_context")
                .or_else(|| m.get("max_context_tokens"))
                .or_else(|| m.get("context_length"))
                .or_else(|| g.and_then(|o| o.get("max_context_tokens"))),
        );
        if let Some(mc) = top_max_ctx {
            self.max_context = Some(mc);
        }
        if let Some(raw_sessions) = m.get("sessions").and_then(Value::as_array) {
            for s in raw_sessions {
                let Some(sobj) = s.as_object() else {
                    continue;
                };
                let smodel = clean_model_name(sobj.get("model").and_then(Value::as_str));
                if live_model.is_none() {
                    live_model = smodel.clone();
                }
                let elapsed_s = non_neg_f64(
                    sobj.get("elapsed_s").or_else(|| sobj.get("elapsed_seconds")),
                )
                .or_else(|| {
                    non_neg_f64(sobj.get("elapsed_ms")).map(|ms| (ms / 100.0).round() / 10.0)
                });
                let speed_tps = non_neg_f64(
                    sobj.get("speed_tps")
                        .or_else(|| sobj.get("decode_tps"))
                        .or_else(|| sobj.get("gen_tps"))
                        .or_else(|| sobj.get("tok_per_s")),
                )
                .map(|v| (v * 10.0).round() / 10.0);
                let max_context = positive_i64(
                    sobj.get("max_context")
                        .or_else(|| sobj.get("max_context_tokens"))
                        .or_else(|| sobj.get("context_length"))
                        .or_else(|| sobj.get("context_window")),
                );
                let prefill_done = non_neg_f64(
                    sobj.get("prefill_done")
                        .or_else(|| sobj.get("prefilled_tokens"))
                        .or_else(|| sobj.get("prefill_tokens_done"))
                        .or_else(|| sobj.get("prefill_tokens_live")),
                )
                .map(|v| v.round() as i64);
                let prefill_total = positive_i64(
                    sobj.get("prefill_total")
                        .or_else(|| sobj.get("prefill_tokens_expected"))
                        .or_else(|| sobj.get("prefill_tokens_total"))
                        .or_else(|| sobj.get("uncached_tokens")),
                );
                if self.max_context.is_none() && max_context.is_some() {
                    self.max_context = max_context;
                }
                sessions.push(SessionSummary {
                    id: clean_session_id(sobj.get("id").or_else(|| sobj.get("request_id"))),
                    router_id: clean_session_id(sobj.get("router_id")),
                    model: smodel,
                    phase: sobj
                        .get("phase")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    context_tokens: json_int_or_zero(sobj.get("context_tokens")),
                    cached_tokens: json_int_or_zero(sobj.get("cached_tokens")),
                    generated_tokens: json_int_or_zero(sobj.get("generated_tokens")),
                    max_context,
                    max_tokens: positive_i64(
                        sobj.get("max_tokens").or_else(|| sobj.get("max_completion_tokens")),
                    ),
                    elapsed_s,
                    speed_tps,
                    memory_bytes: extract_session_memory_bytes(sobj),
                    prefill_done,
                    prefill_total,
                    client: sobj
                        .get("client")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                });
            }
        }
        if let Some(lm) = live_model {
            self.model = Some(lm);
        }
        self.sessions = sessions;
    }

    fn apply_failure(&mut self, note: String, now: f64) {
        let rates_res = self.rates.update(None, now);
        self.ok = false;
        self.note = note;
        self.last_rates_dec = rates_res.dec;
        self.last_rates_pre = rates_res.pre;
        self.last_nm_mem_gb = None;
        self.last_nm_gpu_pct = None;
        self.last_nm_busy = false;
        self.raw_progress = None;
        self.latest = LatestMetrics {
            decode_tps: None,
            prefill_tps: None,
            running: 0,
            waiting: 0,
            prefilling: 0,
            prefill_tokens_live: None,
            prefill_tokens_expected: None,
            prefill_last: rates_res.pre_last,
            prefill_last_age: rates_res.pre_last_age,
            memory_gb: None,
            gpu_pct: None,
            ttft_p50_ms: self.window_5m.ttft_p50_ms,
            ttft_p90_ms: self.window_5m.ttft_p90_ms,
            cache_hit_rate: self.window_5m.cache_hit_rate,
        };
        self.series.push(now, None, None, 0, 0, None, None);
        self.sessions.clear();
    }

    fn to_snapshot_json(&self) -> Value {
        let mut obj = serde_json::Map::new();
        obj.insert("at".into(), json!(self.at));
        obj.insert("box".into(), json!(self.box_name));
        obj.insert("ok".into(), json!(self.ok));
        obj.insert("note".into(), json!(self.note));
        obj.insert("fetched_at".into(), json!(self.fetched_at));
        if let Some(mem_total) = self.mem_total_gb {
            obj.insert("mem_total_gb".into(), json!(mem_total));
        }
        if let Some(ref chip) = self.chip {
            obj.insert("chip".into(), json!(chip));
        }
        if let Some(c) = self.cpu_cores {
            obj.insert("cpu_cores".into(), json!(c));
        }
        if let Some(g) = self.gpu_cores {
            obj.insert("gpu_cores".into(), json!(g));
        }
        if let Some(ref model) = self.model {
            obj.insert("model".into(), json!(model));
        }
        if let Some(max_ctx) = self.max_context {
            obj.insert("max_context".into(), json!(max_ctx));
        }
        let mut latest_obj = serde_json::json!({
            "decode_tps": self.latest.decode_tps,
            "prefill_tps": self.latest.prefill_tps,
            "running": self.latest.running,
            "waiting": self.latest.waiting,
            "prefilling": self.latest.prefilling,
            "memory_gb": self.latest.memory_gb,
            "gpu_pct": self.latest.gpu_pct,
            "ttft_p50_ms": self.latest.ttft_p50_ms,
            "ttft_p90_ms": self.latest.ttft_p90_ms,
            "cache_hit_rate": self.latest.cache_hit_rate,
        });
        if let Some(lm) = latest_obj.as_object_mut() {
            if let Some(v) = self.latest.prefill_tokens_live {
                lm.insert("prefill_tokens_live".into(), json!(v));
            }
            if let Some(v) = self.latest.prefill_tokens_expected {
                lm.insert("prefill_tokens_expected".into(), json!(v));
            }
            if let Some(v) = self.latest.prefill_last {
                lm.insert("prefill_last".into(), json!(v));
            }
            if let Some(v) = self.latest.prefill_last_age {
                lm.insert("prefill_last_age".into(), json!(v));
            }
        }
        obj.insert("latest".into(), latest_obj);
        obj.insert("series".into(), self.series.to_json());
        obj.insert(
            "window_5m".into(),
            json!({
                "ttft_p50_ms": self.window_5m.ttft_p50_ms,
                "ttft_p90_ms": self.window_5m.ttft_p90_ms,
                "cache_hit_rate": self.window_5m.cache_hit_rate,
                "requests": self.window_5m.requests,
            }),
        );
        obj.insert("sessions".into(), json!(self.sessions));
        Value::Object(obj)
    }

    fn to_node_metrics(&self, now: f64) -> NodeMetrics {
        let (decode_last, prefill_last, decode_last_age, prefill_last_age) =
            self.rates.last_fields(now);
        NodeMetrics {
            fetched_at: self.fetched_at,
            ok: self.ok,
            gpu_pct: self.last_nm_gpu_pct,
            mem_gb: self.last_nm_mem_gb,
            mem_total_gb: self.mem_total_gb,
            decode_tps: self.last_rates_dec,
            prefill_tps: self.last_rates_pre,
            decode_last,
            prefill_last,
            decode_last_age,
            prefill_last_age,
            busy: self.last_nm_busy,
        }
    }
}

struct BackendSlot {
    spec: BackendSpec,
    in_flight: AtomicBool,
    state: Mutex<BackendState>,
}

struct InFlightGuard<'a>(&'a AtomicBool);

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, AtomicOrdering::Release);
    }
}

const MAX_PROPS_BODY_BYTES: usize = 512 * 1024;

async fn http_fetch_json_path_io<IO>(
    stream: IO,
    path: &str,
    host_header: &str,
    api_key: Option<&str>,
    max_bytes: usize,
) -> (bool, Option<Value>, String)
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let io = TokioIo::new(stream);
    let (mut sender, conn) = match hyper::client::conn::http1::handshake(io).await {
        Ok(parts) => parts,
        Err(_) => return (false, None, "server unreachable".to_string()),
    };
    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = Request::builder()
        .method("GET")
        .uri(path)
        .header(header::HOST, host_header)
        .header(header::CONNECTION, "close");
    if let Some(key) = api_key {
        if !key.is_empty() {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {key}"));
        }
    }
    let req = match builder.body(Empty::<Bytes>::new()) {
        Ok(r) => r,
        Err(_) => {
            conn_task.abort();
            return (false, None, "fetch error".to_string());
        }
    };

    let resp = match sender.send_request(req).await {
        Ok(r) => r,
        Err(_) => {
            conn_task.abort();
            return (false, None, "server unreachable".to_string());
        }
    };

    let status = resp.status().as_u16();
    if status != 200 {
        conn_task.abort();
        let note = if status == 502 {
            "server unreachable".to_string()
        } else {
            format!("{path} answered {status}")
        };
        return (false, None, note);
    }

    let body = match Limited::new(resp.into_body(), max_bytes).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            conn_task.abort();
            return (false, None, "invalid response".to_string());
        }
    };
    conn_task.abort();

    match serde_json::from_slice::<Value>(&body) {
        Ok(val) if val.is_object() => (true, Some(val), String::new()),
        Ok(_) => (false, None, "invalid json".to_string()),
        Err(_) => (false, None, "invalid json".to_string()),
    }
}

#[cfg(test)]
async fn http_fetch_metrics_io<IO>(
    stream: IO,
    host_header: &str,
    api_key: Option<&str>,
) -> (bool, Option<Value>, String)
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    http_fetch_json_path_io(
        stream,
        "/metrics.json",
        host_header,
        api_key,
        MAX_METRICS_BODY_BYTES,
    )
    .await
}

async fn http_fetch_metrics(
    backend: &BackendSpec,
    api_key: Option<&str>,
) -> (bool, Option<Value>, String) {
    if backend.scheme != "http" {
        return (false, None, "https not supported".to_string());
    }
    let addr = backend.addr();
    let stream = match TcpStream::connect(&addr).await {
        Ok(s) => s,
        Err(_) => return (false, None, "server unreachable".to_string()),
    };
    http_fetch_json_path_io(stream, "/metrics.json", &addr, api_key, MAX_METRICS_BODY_BYTES).await
}

async fn http_fetch_props(backend: &BackendSpec, api_key: Option<&str>) -> Option<Value> {
    if backend.scheme != "http" {
        return None;
    }
    let addr = backend.addr();
    let stream = TcpStream::connect(&addr).await.ok()?;
    let (ok, val, _) =
        http_fetch_json_path_io(stream, "/props", &addr, api_key, MAX_PROPS_BODY_BYTES).await;
    if ok { val } else { None }
}

async fn http_fetch_models(backend: &BackendSpec, api_key: Option<&str>) -> Option<Value> {
    if backend.scheme != "http" {
        return None;
    }
    let addr = backend.addr();
    let stream = TcpStream::connect(&addr).await.ok()?;
    let (ok, val, _) =
        http_fetch_json_path_io(stream, "/v1/models", &addr, api_key, MAX_PROPS_BODY_BYTES).await;
    if ok { val } else { None }
}

/// Polls backend `/metrics.json` endpoints and computes live rates, 5m windows, and watchdog progress.
pub struct BackendSampler {
    api_key: Option<String>,
    interval_s: f64,
    slots: Vec<BackendSlot>,
    by_name: HashMap<String, usize>,
    by_box: HashMap<String, Vec<usize>>,
    fetcher: FetcherFn,
    props_fetcher: Option<PropsFetcherFn>,
    models_fetcher: Option<PropsFetcherFn>,
    clock: ClockFn,
}

impl BackendSampler {
    pub fn new(
        backends: Vec<BackendSpec>,
        api_key: Option<String>,
        interval_s: f64,
        history: usize,
    ) -> Arc<Self> {
        let fetcher: FetcherFn =
            Arc::new(|spec, key| Box::pin(http_fetch_metrics(spec, key)));
        let props_fetcher: PropsFetcherFn =
            Arc::new(|spec, key| Box::pin(http_fetch_props(spec, key)));
        let models_fetcher: PropsFetcherFn =
            Arc::new(|spec, key| Box::pin(http_fetch_models(spec, key)));
        let clock: ClockFn = Arc::new(unix_now_s);
        Self::new_with_all_hooks(
            backends,
            api_key,
            interval_s,
            history,
            fetcher,
            Some(props_fetcher),
            Some(models_fetcher),
            clock,
            true,
        )
    }

    #[cfg(test)]
    fn new_with_hooks(
        backends: Vec<BackendSpec>,
        api_key: Option<String>,
        interval_s: f64,
        history: usize,
        fetcher: FetcherFn,
        clock: ClockFn,
    ) -> Arc<Self> {
        Self::new_with_all_hooks(backends, api_key, interval_s, history, fetcher, None, None, clock, false)
    }

    #[allow(clippy::too_many_arguments)]
    fn new_with_all_hooks(
        backends: Vec<BackendSpec>,
        api_key: Option<String>,
        interval_s: f64,
        history: usize,
        fetcher: FetcherFn,
        props_fetcher: Option<PropsFetcherFn>,
        models_fetcher: Option<PropsFetcherFn>,
        clock: ClockFn,
        seed_local_hw: bool,
    ) -> Arc<Self> {
        let interval_s = if interval_s.is_finite() && interval_s > 0.0 {
            interval_s
        } else {
            0.1
        };
        let history = history.max(1);
        let mut slots = Vec::with_capacity(backends.len());
        let mut by_name = HashMap::with_capacity(backends.len());
        let mut by_box: HashMap<String, Vec<usize>> = HashMap::new();

        for (idx, spec) in backends.into_iter().enumerate() {
            by_name.insert(spec.name.clone(), idx);
            if !spec.box_name.is_empty() {
                by_box.entry(spec.box_name.clone()).or_default().push(idx);
            }
            let mut state = BackendState::new(&spec, history);
            if seed_local_hw
                && (crate::hw::is_local_host(&spec.host)
                    || (!spec.box_name.is_empty() && crate::hw::is_local_host(&spec.box_name)))
            {
                state.merge_hardware(crate::hw::local_hardware());
            }
            slots.push(BackendSlot {
                spec,
                in_flight: AtomicBool::new(false),
                state: Mutex::new(state),
            });
        }

        Arc::new(Self {
            api_key,
            interval_s,
            slots,
            by_name,
            by_box,
            fetcher,
            props_fetcher,
            models_fetcher,
            clock,
        })
    }

    /// Spawns the periodic background polling loop until `shutdown` becomes `true`.
    pub fn start(
        self: &Arc<Self>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let sampler = Arc::clone(self);
        tokio::spawn(async move {
            let interval = crate::util::safe_duration_secs(
                sampler.interval_s,
                0.05,
                crate::util::MAX_SAFE_DURATION_SECS,
            );
            loop {
                if *shutdown.borrow() {
                    break;
                }
                let t0 = tokio::time::Instant::now();
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = sampler.sample_once() => {}
                }
                if *shutdown.borrow() {
                    break;
                }
                let elapsed = t0.elapsed();
                if elapsed < interval {
                    let remaining = interval - elapsed;
                    tokio::select! {
                        biased;
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                break;
                            }
                        }
                        _ = tokio::time::sleep(remaining) => {}
                    }
                }
            }
        })
    }

    /// Polls all configured backends concurrently with per-fetch timeout `interval_s`.
    /// Never holds any lock across `.await`.
    pub async fn sample_once(&self) {
        if self.slots.is_empty() {
            return;
        }
        let sample_now = (self.clock)();
        let timeout_dur = crate::util::safe_duration_secs(
            self.interval_s,
            0.05,
            crate::util::MAX_SAFE_DURATION_SECS,
        );

        let futs = self.slots.iter().map(|slot| async move {
            if slot
                .in_flight
                .compare_exchange(false, true, AtomicOrdering::AcqRel, AtomicOrdering::Acquire)
                .is_err()
            {
                let mut st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                st.apply_failure("timeout".to_string(), sample_now);
                return;
            }
            let _guard = InFlightGuard(&slot.in_flight);

            let res = tokio::time::timeout(
                timeout_dur,
                (self.fetcher)(&slot.spec, self.api_key.as_deref()),
            )
            .await;

            let (mut need_props, need_models) = {
                let mut st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                match res {
                    Ok((true, Some(payload), _)) => {
                        st.apply_success(&payload, sample_now);
                        let props = !st.props_fetched && st.has_missing_hardware();
                        let models_stale = st
                            .models_fetched_at
                            .is_none_or(|t| (sample_now - t).abs() >= MODELS_REFRESH_S);
                        let models = self.models_fetcher.is_some()
                            && models_stale
                            && (st.model.is_none() || st.sessions.is_empty());
                        (props, models)
                    }
                    Ok((_, _, note)) => {
                        st.apply_failure(note, sample_now);
                        (false, false)
                    }
                    Err(_) => {
                        st.apply_failure("timeout".to_string(), sample_now);
                        (false, false)
                    }
                }
            };

            if need_models {
                if let Some(ref mf) = self.models_fetcher {
                    let models_timeout = timeout_dur.min(std::time::Duration::from_secs(2));
                    let models_val = tokio::time::timeout(
                        models_timeout,
                        mf(&slot.spec, self.api_key.as_deref()),
                    )
                    .await
                    .ok()
                    .flatten();
                    let mut st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(model) = models_val.as_ref().and_then(extract_model_from_models_json) {
                        st.model = Some(model);
                    } else if st.model.is_none() && !st.props_fetched {
                        need_props = true;
                    }
                    st.models_fetched_at = Some(sample_now);
                }
            }

            if need_props {
                if let Some(ref pf) = self.props_fetcher {
                    let props_timeout = timeout_dur.min(std::time::Duration::from_secs(2));
                    let props_val = tokio::time::timeout(
                        props_timeout,
                        pf(&slot.spec, self.api_key.as_deref()),
                    )
                    .await
                    .ok()
                    .flatten();
                    let mut st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(val) = props_val {
                        let hw = crate::hw::extract_hardware_from_json(&val);
                        st.merge_hardware(&hw);
                        if st.model.is_none() {
                            st.model = extract_model_from_props_json(&val);
                        }
                    }
                    st.props_fetched = true;
                }
            }
        });

        join_all(futs).await;
    }

    /// Directly ingests a sample for deterministic unit tests.
    pub fn ingest_sample(
        &self,
        backend_name: &str,
        metrics: Option<Value>,
        note: String,
        now: f64,
    ) {
        let Some(&idx) = self.by_name.get(backend_name) else {
            return;
        };
        let mut st = self.slots[idx]
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match metrics {
            Some(ref payload) => st.apply_success(payload, now),
            None => st.apply_failure(note, now),
        }
    }
}

impl SamplerApi for BackendSampler {
    fn snapshot(&self) -> Value {
        let now = (self.clock)();
        let mut backends_out = Map::with_capacity(self.slots.len());
        for slot in &self.slots {
            let (name, entry) = {
                let st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                (st.name.clone(), st.to_snapshot_json())
            };
            backends_out.insert(name, entry);
        }
        json!({
            "now": now,
            "interval_s": self.interval_s,
            "backends": Value::Object(backends_out),
        })
    }

    fn node_metrics(&self, box_name: &str) -> Option<NodeMetrics> {
        if box_name.is_empty() {
            return None;
        }
        let matches = self.by_box.get(box_name)?;
        if matches.is_empty() {
            return None;
        }
        let now = (self.clock)();
        let mut fallback: Option<NodeMetrics> = None;
        for &idx in matches {
            let st = self.slots[idx]
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let nm = st.to_node_metrics(now);
            if nm.ok {
                return Some(nm);
            }
            if fallback.is_none() {
                fallback = Some(nm);
            }
        }
        fallback
    }

    fn raw_progress(&self, backend_name: &str) -> Option<RawProgressCounters> {
        let &idx = self.by_name.get(backend_name)?;
        let st = self.slots[idx]
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if st.ok { st.raw_progress } else { None }
    }

    fn primary_loaded_model(&self) -> Option<String> {
        let mut fallback: Option<String> = None;
        for slot in &self.slots {
            let st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ref m) = st.model {
                if !m.trim().is_empty() {
                    if st.ok {
                        return Some(m.clone());
                    }
                    if fallback.is_none() {
                        fallback = Some(m.clone());
                    }
                }
            }
        }
        fallback
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn spec(name: &str, host: &str, port: u16, box_name: &str, mem_total_gb: Option<f64>) -> BackendSpec {
        BackendSpec {
            name: name.to_string(),
            url: format!("http://{host}:{port}"),
            scheme: "http".to_string(),
            host: host.to_string(),
            port,
            box_name: box_name.to_string(),
            mem_total_gb,
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn rates_metrics(
        start: f64,
        gen_live: i64,
        pre_live: i64,
        running: i64,
        prefilling: i64,
        gen_total: i64,
        pre_total: i64,
        dec_s: f64,
        pre_s: f64,
    ) -> Value {
        json!({
            "gauges": {
                "process_start_time_seconds": start,
                "generation_tokens_live": gen_live,
                "prefill_tokens_live": pre_live,
                "requests_running": running,
                "requests_prefilling": prefilling,
            },
            "counters": {
                "generation_tokens_total": gen_total,
                "prefill_tokens_total": pre_total,
            },
            "histograms": {
                "decode_time_seconds": {"sum": dec_s},
                "prefill_time_seconds": {"sum": pre_s},
            },
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn full_payload(
        start: f64,
        gen_live: i64,
        pre_live: i64,
        running: i64,
        waiting: i64,
        prefilling: i64,
        memory_mb: f64,
        gpu_pct: f64,
        gen_total: i64,
        pre_total: i64,
        dec_s: f64,
        pre_s: f64,
        cache_hits: i64,
        cache_queries: i64,
        requests_total: i64,
        ttft_key: &str,
        ttft_buckets: Option<Value>,
        sessions: Value,
        recent_requests: Option<Value>,
    ) -> Value {
        let mut hist = Map::new();
        hist.insert("decode_time_seconds".to_string(), json!({"sum": dec_s}));
        hist.insert("prefill_time_seconds".to_string(), json!({"sum": pre_s}));
        if let Some(tb) = ttft_buckets {
            hist.insert(ttft_key.to_string(), tb);
        }
        let mut doc = json!({
            "gauges": {
                "process_start_time_seconds": start,
                "generation_tokens_live": gen_live,
                "prefill_tokens_live": pre_live,
                "requests_running": running,
                "requests_waiting": waiting,
                "requests_prefilling": prefilling,
                "memory_mb": memory_mb,
                "gpu_utilization_pct": gpu_pct,
            },
            "counters": {
                "generation_tokens_total": gen_total,
                "prefill_tokens_total": pre_total,
                "prefix_cache_hits_total": cache_hits,
                "prefix_cache_queries_total": cache_queries,
                "requests_total": requests_total,
            },
            "histograms": Value::Object(hist),
            "sessions": sessions,
        });
        if let Some(rr) = recent_requests {
            doc.as_object_mut()
                .unwrap()
                .insert("recent_requests".to_string(), rr);
        }
        doc
    }

    #[test]
    fn test_window_constant() {
        assert_eq!(WINDOW_S, 8.0);
    }

    #[test]
    fn test_rates_nonzero_mid_stream_live_rates() {
        let mut r = Rates::new();

        // t=0: prefill begins, *_total counters are still 0
        let out0 = r.update(Some(&rates_metrics(1000.0, 0, 0, 0, 1, 0, 0, 0.0, 0.0)), 0.0);
        assert!(out0.serving);
        assert_eq!(out0.dec, Some(0.0));
        assert_eq!(out0.pre, Some(0.0));

        // t=1: prefill live jumps by 1000 tokens while counters stay 0
        let out1 = r.update(Some(&rates_metrics(1000.0, 0, 1000, 0, 1, 0, 0, 0.0, 0.0)), 1.0);
        assert_eq!(out1.pre, Some(1000.0));
        assert_eq!(out1.dec, Some(0.0));

        // t=2: prefill finishes (prefilling=0) and decode begins; totals still 0
        let out2 = r.update(Some(&rates_metrics(1000.0, 30, 0, 1, 0, 0, 0, 0.0, 0.0)), 2.0);
        assert_eq!(out2.pre, Some(0.0));
        assert_eq!(out2.dec, Some(15.0));

        // t=3: lumpy decode progresses, totals still 0
        let out3 = r.update(Some(&rates_metrics(1000.0, 90, 0, 1, 0, 0, 0, 0.0, 0.0)), 3.0);
        assert_eq!(out3.dec, Some(30.0));
        assert_eq!(out3.dec_last, None);

        // t=4: request completes, running=0, totals & histograms update
        let out4 = r.update(
            Some(&rates_metrics(1000.0, 90, 0, 0, 0, 90, 1000, 2.0, 1.0)),
            4.0,
        );
        assert_eq!(out4.dec, Some(0.0));
        assert_eq!(out4.pre, Some(0.0));
        assert_eq!(out4.dec_last, Some(45.0));
        assert_eq!(out4.pre_last, Some(1000.0));
        assert_eq!(out4.dec_last_age, Some(0.0));
        assert_eq!(out4.pre_last_age, Some(0.0));
    }

    #[test]
    fn test_rates_restart_resets_window() {
        let mut r = Rates::new();
        r.update(Some(&rates_metrics(100.0, 50, 0, 1, 0, 0, 0, 0.0, 0.0)), 10.0);
        let out = r.update(Some(&rates_metrics(100.0, 100, 0, 1, 0, 0, 0, 0.0, 0.0)), 11.0);
        assert_eq!(out.dec, Some(50.0));

        // Server restarts with new process_start_time_seconds and reset gen_live
        let out_restart = r.update(Some(&rates_metrics(200.0, 10, 0, 1, 0, 0, 0, 0.0, 0.0)), 12.0);
        assert_eq!(out_restart.dec, Some(0.0));

        let out_after = r.update(Some(&rates_metrics(200.0, 40, 0, 1, 0, 0, 0, 0.0, 0.0)), 13.0);
        assert_eq!(out_after.dec, Some(30.0));
    }

    #[test]
    fn test_rates_exact_parity_with_golden_sequence() {
        let sequence = vec![
            (0.0, Some(rates_metrics(10.0, 0, 0, 0, 0, 0, 0, 0.0, 0.0))),
            (1.0, Some(rates_metrics(10.0, 0, 500, 0, 1, 0, 0, 0.0, 0.0))),
            (2.0, Some(rates_metrics(10.0, 0, 1500, 0, 1, 0, 0, 0.0, 0.0))),
            (3.0, Some(rates_metrics(10.0, 20, 300, 1, 1, 0, 0, 0.0, 0.0))),
            (4.0, Some(rates_metrics(10.0, 60, 0, 1, 0, 0, 0, 0.0, 0.0))),
            (10.5, Some(rates_metrics(10.0, 260, 0, 1, 0, 0, 0, 0.0, 0.0))),
            (12.0, Some(rates_metrics(10.0, 260, 0, 0, 0, 260, 1800, 6.5, 2.0))),
            (14.0, None),
            (15.0, Some(rates_metrics(11.0, 15, 200, 1, 1, 0, 0, 0.0, 0.0))),
            (16.0, Some(rates_metrics(11.0, 55, 0, 1, 0, 0, 0, 0.0, 0.0))),
        ];

        let mut r = Rates::new();
        let outputs: Vec<RateSample> = sequence
            .iter()
            .map(|(t, payload)| r.update(payload.as_ref(), *t))
            .collect();

        assert_eq!(outputs[0].dec, Some(0.0));
        assert_eq!(outputs[2].pre, Some(1000.0));
        assert_eq!(outputs[3].pre, Some(500.0));
        assert_eq!(outputs[3].dec, Some(10.0));
        assert_eq!(outputs[4].pre, Some(0.0));
        assert_eq!(outputs[6].dec_last, Some(40.0));
        assert_eq!(outputs[6].pre_last, Some(900.0));
        assert!(!outputs[7].serving);
        assert_eq!(outputs[7].dec, None);
        assert_eq!(outputs[7].pre, None);
        assert_eq!(outputs[7].running, None);
        assert_eq!(outputs[7].dec_last_age, Some(2.0));
        assert_eq!(outputs[7].pre_last_age, Some(2.0));
        assert_eq!(outputs[9].dec, Some(40.0));
    }

    #[test]
    fn test_snapshot_shape_and_excludes_recent_requests() {
        let now_bits = Arc::new(AtomicU64::new(100.0_f64.to_bits()));
        let now_clone = Arc::clone(&now_bits);
        let clock: ClockFn = Arc::new(move || f64::from_bits(now_clone.load(AtomicOrdering::SeqCst)));

        let b1 = spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0));
        let sampler = BackendSampler::new_with_hooks(
            vec![b1],
            None,
            1.0,
            10,
            Arc::new(|_, _| Box::pin(async { (false, None, "unused".to_string()) })),
            clock,
        );

        let init_snap = sampler.snapshot();
        let init_obj = init_snap.as_object().unwrap();
        assert_eq!(init_obj.len(), 3);
        assert_eq!(init_obj["now"], json!(100.0));
        assert_eq!(init_obj["interval_s"], json!(1.0));
        let s1 = init_obj["backends"]["S1"].as_object().unwrap();
        assert_eq!(s1.len(), 10);
        for key in ["at", "box", "ok", "note", "fetched_at", "mem_total_gb", "latest", "series", "window_5m", "sessions"] {
            assert!(s1.contains_key(key), "missing key {key}");
        }
        assert_eq!(s1["at"], json!("127.0.0.1:11311"));
        assert_eq!(s1["box"], json!("studio1"));
        assert_eq!(s1["ok"], json!(false));
        assert!(s1["fetched_at"].is_null());
        assert_eq!(s1["latest"].as_object().unwrap().len(), 10);
        assert_eq!(s1["series"].as_object().unwrap().len(), 7);
        assert_eq!(s1["window_5m"].as_object().unwrap().len(), 4);

        now_bits.store(101.0_f64.to_bits(), AtomicOrdering::SeqCst);
        let payload = full_payload(
            1000.0,
            100,
            0,
            1,
            2,
            0,
            131072.0,
            77.5,
            0,
            0,
            0.0,
            0.0,
            0,
            0,
            0,
            "time_to_first_token_ms",
            None,
            json!([{
                "phase": "decode",
                "context_tokens": 1024,
                "cached_tokens": 512,
                "generated_tokens": 64,
                "client": "10.0.0.5",
            }]),
            Some(json!([{"prompt_tail": "SECRET PROMPT", "id": "r1"}])),
        );
        sampler.ingest_sample("S1", Some(payload), String::new(), 101.0);

        let snap = sampler.snapshot();
        let raw = serde_json::to_string(&snap).unwrap();
        assert!(!raw.contains("recent_requests"));
        assert!(!raw.contains("SECRET PROMPT"));

        let s1 = &snap["backends"]["S1"];
        assert_eq!(s1["ok"], json!(true));
        assert_eq!(s1["note"], json!(""));
        assert_eq!(s1["fetched_at"], json!(101.0));
        assert_eq!(s1["latest"]["running"], json!(1));
        assert_eq!(s1["latest"]["waiting"], json!(2));
        assert_eq!(s1["latest"]["memory_gb"], json!(128.0));
        assert_eq!(s1["latest"]["gpu_pct"], json!(77.5));
        assert_eq!(s1["sessions"][0]["phase"], json!("decode"));
        assert_eq!(s1["sessions"][0]["context_tokens"], json!(1024));
        assert_eq!(s1["series"]["t"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn test_window_5m_ttft_cache_hit_and_restart_resets() {
        let b1 = spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0));
        let sampler = BackendSampler::new(vec![b1], None, 1.0, 10);

        // t=1000 baseline
        let p0 = full_payload(
            500.0, 0, 0, 0, 0, 0, 65536.0, 42.5, 0, 0, 0.0, 0.0,
            50, 100, 100,
            "time_to_first_token_ms",
            Some(json!({"buckets": {"10": 10, "50": 20, "100": 30, "+Inf": 30}, "count": 30})),
            json!([]),
            None,
        );
        sampler.ingest_sample("S1", Some(p0), String::new(), 1000.0);
        let w0 = &sampler.snapshot()["backends"]["S1"]["window_5m"];
        assert_eq!(w0["requests"], json!(0));
        assert!(w0["ttft_p50_ms"].is_null());
        assert!(w0["cache_hit_rate"].is_null());

        // t=1010: +20 requests, +15 hits / +20 queries
        let p1 = full_payload(
            500.0, 0, 0, 0, 0, 0, 65536.0, 42.5, 0, 0, 0.0, 0.0,
            65, 120, 120,
            "time_to_first_token_ms",
            Some(json!({"buckets": {"10": 15, "50": 35, "100": 50, "+Inf": 50}, "count": 50})),
            json!([]),
            None,
        );
        sampler.ingest_sample("S1", Some(p1), String::new(), 1010.0);
        let snap1 = sampler.snapshot();
        let s1 = &snap1["backends"]["S1"];
        let w1 = &s1["window_5m"];
        assert_eq!(w1["requests"], json!(20));
        assert!((w1["cache_hit_rate"].as_f64().unwrap() - 0.75).abs() < 1e-4);
        assert!((w1["ttft_p50_ms"].as_f64().unwrap() - 30.0).abs() < 1e-2);
        assert!((w1["ttft_p90_ms"].as_f64().unwrap() - 80.0).abs() < 1e-2);
        assert_eq!(s1["latest"]["ttft_p50_ms"], w1["ttft_p50_ms"]);
        assert_eq!(s1["latest"]["ttft_p90_ms"], w1["ttft_p90_ms"]);
        assert_eq!(s1["latest"]["cache_hit_rate"], w1["cache_hit_rate"]);

        // Restart 1: process_start_time_seconds changes -> resets 5m window
        let p2 = full_payload(
            600.0, 0, 0, 0, 0, 0, 65536.0, 42.5, 0, 0, 0.0, 0.0,
            0, 0, 0,
            "time_to_first_token_seconds",
            Some(json!({
                "buckets": [
                    {"le": 0.01, "count": 0},
                    {"le": 0.05, "count": 0},
                    {"le": "+Inf", "count": 0},
                ],
                "count": 0,
            })),
            json!([]),
            None,
        );
        sampler.ingest_sample("S1", Some(p2), String::new(), 1020.0);
        let w2 = &sampler.snapshot()["backends"]["S1"]["window_5m"];
        assert_eq!(w2["requests"], json!(0));
        assert!(w2["ttft_p50_ms"].is_null());
        assert!(w2["cache_hit_rate"].is_null());

        // t=1030 and t=1040 in seconds list-of-dicts format
        let p3 = full_payload(
            600.0, 0, 0, 0, 0, 0, 65536.0, 42.5, 0, 0, 0.0, 0.0,
            5, 10, 10,
            "time_to_first_token_seconds",
            Some(json!({
                "buckets": [
                    {"le": 0.01, "count": 5},
                    {"le": 0.05, "count": 10},
                    {"le": "+Inf", "count": 10},
                ],
                "count": 10,
            })),
            json!([]),
            None,
        );
        sampler.ingest_sample("S1", Some(p3), String::new(), 1030.0);

        let p4 = full_payload(
            600.0, 0, 0, 0, 0, 0, 65536.0, 42.5, 0, 0, 0.0, 0.0,
            10, 20, 20,
            "time_to_first_token_seconds",
            Some(json!({
                "buckets": [
                    {"le": 0.01, "count": 5},
                    {"le": 0.05, "count": 20},
                    {"le": "+Inf", "count": 20},
                ],
                "count": 20,
            })),
            json!([]),
            None,
        );
        sampler.ingest_sample("S1", Some(p4), String::new(), 1040.0);
        let w4 = &sampler.snapshot()["backends"]["S1"]["window_5m"];
        assert_eq!(w4["requests"], json!(20));
        assert!((w4["cache_hit_rate"].as_f64().unwrap() - 0.5).abs() < 1e-4);
        assert!((w4["ttft_p50_ms"].as_f64().unwrap() - 23.33).abs() < 1e-2);
        assert!((w4["ttft_p90_ms"].as_f64().unwrap() - 44.67).abs() < 1e-2);

        // Restart 2: counter drop WITHOUT start time changing -> resets 5m window
        let p5 = full_payload(
            600.0, 0, 0, 0, 0, 0, 65536.0, 42.5, 0, 0, 0.0, 0.0,
            1, 2, 2,
            "time_to_first_token_seconds",
            Some(json!({
                "buckets": [
                    {"le": 0.01, "count": 1},
                    {"le": 0.05, "count": 2},
                    {"le": "+Inf", "count": 2},
                ],
                "count": 2,
            })),
            json!([]),
            None,
        );
        sampler.ingest_sample("S1", Some(p5), String::new(), 1050.0);
        let w5 = &sampler.snapshot()["backends"]["S1"]["window_5m"];
        assert_eq!(w5["requests"], json!(0));
        assert!(w5["ttft_p50_ms"].is_null());
        assert!(w5["cache_hit_rate"].is_null());
    }

    #[test]
    fn test_window_5m_prunes_samples_older_than_300s_and_bounds_series() {
        let b1 = spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0));
        let sampler = BackendSampler::new(vec![b1], None, 1.0, 5);

        let mk = |req, hits, queries| {
            full_payload(
                1000.0, 0, 0, 0, 0, 0, 65536.0, 42.5, 0, 0, 0.0, 0.0,
                hits, queries, req, "time_to_first_token_ms", None, json!([]), None,
            )
        };

        sampler.ingest_sample("S1", Some(mk(10, 5, 10)), String::new(), 0.0);
        sampler.ingest_sample("S1", Some(mk(20, 15, 20)), String::new(), 10.0);
        assert_eq!(sampler.snapshot()["backends"]["S1"]["window_5m"]["requests"], json!(10));

        // Advance past 300s from t=0 while keeping t=10 inside 300s (305 - 10 = 295 <= 300)
        sampler.ingest_sample("S1", Some(mk(25, 20, 25)), String::new(), 305.0);
        assert_eq!(sampler.snapshot()["backends"]["S1"]["window_5m"]["requests"], json!(5));

        for i in 1..=6 {
            sampler.ingest_sample("S1", Some(mk(25, 20, 25)), String::new(), 305.0 + i as f64);
        }
        let series = sampler.snapshot()["backends"]["S1"]["series"]
            .as_object()
            .unwrap()
            .clone();
        for (_, arr) in series {
            assert_eq!(arr.as_array().unwrap().len(), 5);
        }
    }

    #[test]
    fn test_node_metrics_and_raw_progress_contract() {
        let now_bits = Arc::new(AtomicU64::new(500.0_f64.to_bits()));
        let now_clone = Arc::clone(&now_bits);
        let clock: ClockFn = Arc::new(move || f64::from_bits(now_clone.load(AtomicOrdering::SeqCst)));

        let b1 = spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0));
        let sampler = BackendSampler::new_with_hooks(
            vec![b1],
            None,
            1.0,
            10,
            Arc::new(|_, _| Box::pin(async { (false, None, "unused".to_string()) })),
            clock,
        );

        assert!(sampler.node_metrics("unknown-box").is_none());
        assert!(sampler.node_metrics("").is_none());
        assert!(sampler.raw_progress("S1").is_none());
        assert!(sampler.raw_progress("unknown").is_none());

        let nm0 = sampler.node_metrics("studio1").unwrap();
        assert!(!nm0.ok);
        assert_eq!(nm0.fetched_at, None);
        assert_eq!(nm0.mem_total_gb, Some(256.0));
        assert!(!nm0.busy);

        // Successful sample
        now_bits.store(501.0_f64.to_bits(), AtomicOrdering::SeqCst);
        let p = full_payload(
            1000.0, 100, 25, 1, 2, 0, 65536.0, 55.0,
            500, 1200, 2.0, 1.0, 0, 0, 10,
            "time_to_first_token_ms", None, json!([]), None,
        );
        sampler.ingest_sample("S1", Some(p), String::new(), 501.0);

        let nm1 = sampler.node_metrics("studio1").unwrap();
        assert!(nm1.ok);
        assert_eq!(nm1.fetched_at, Some(501.0));
        assert_eq!(nm1.mem_gb, Some(64.0));
        assert_eq!(nm1.mem_total_gb, Some(256.0));
        assert_eq!(nm1.gpu_pct, Some(55.0));
        assert!(nm1.busy);

        let rp1 = sampler.raw_progress("S1").unwrap();
        assert_eq!(
            rp1,
            RawProgressCounters {
                fetched_at: 501.0,
                inflight: 3,    // running(1) + waiting(2)
                prefilling: 0,
                progress_sum: 1825, // 500 + 1200 + 100 + 25
            }
        );

        // Failed sample keeps fetched_at in node_metrics, but raw_progress returns None!
        now_bits.store(520.0_f64.to_bits(), AtomicOrdering::SeqCst);
        sampler.ingest_sample("S1", None, "server unreachable".to_string(), 520.0);

        let nm2 = sampler.node_metrics("studio1").unwrap();
        assert!(!nm2.ok);
        assert_eq!(nm2.fetched_at, Some(501.0));
        assert_eq!(nm2.gpu_pct, None);
        assert_eq!(nm2.mem_gb, None);
        assert!(!nm2.busy);

        assert!(sampler.raw_progress("S1").is_none());
    }

    #[test]
    fn test_ttft_ms_alias_and_memory_gb_gauge() {
        let b1 = spec("S1", "127.0.0.1", 11311, "studio1", Some(128.0));
        let b2 = spec("S2", "127.0.0.1", 11312, "studio2", Some(256.0));
        let sampler = BackendSampler::new(vec![b1, b2], None, 1.0, 10);

        let s1_p1 = json!({
            "gauges": {
                "requests_running": 0,
                "requests_prefilling": 0,
                "memory_gb": 32.5,
                "gpu_utilization_pct": 12.0,
            },
            "counters": {},
            "histograms": {
                "ttft_ms": {
                    "buckets": [{"le": 20, "count": 5}, {"le": 100, "count": 10}],
                    "count": 10,
                }
            },
        });
        sampler.ingest_sample("S1", Some(s1_p1), String::new(), 10.0);
        sampler.ingest_sample("S2", None, "server unreachable".to_string(), 10.0);

        let s1_p2 = json!({
            "gauges": {
                "requests_running": 0,
                "requests_prefilling": 0,
                "memory_gb": 32.5,
                "gpu_utilization_pct": 12.0,
            },
            "counters": {},
            "histograms": {
                "ttft_ms": {
                    "buckets": [{"le": 20, "count": 15}, {"le": 100, "count": 20}],
                    "count": 20,
                }
            },
        });
        sampler.ingest_sample("S1", Some(s1_p2), String::new(), 20.0);

        let snap = sampler.snapshot();
        assert_eq!(snap["backends"]["S1"]["ok"], json!(true));
        assert_eq!(snap["backends"]["S1"]["latest"]["memory_gb"], json!(32.5));
        assert_eq!(snap["backends"]["S1"]["window_5m"]["requests"], json!(10));
        assert!((snap["backends"]["S1"]["window_5m"]["ttft_p50_ms"].as_f64().unwrap() - 10.0).abs() < 1e-2);
        assert_eq!(snap["backends"]["S2"]["ok"], json!(false));
        assert_eq!(sampler.node_metrics("studio1").unwrap().mem_gb, Some(32.5));
        assert_eq!(sampler.node_metrics("studio2").unwrap().mem_gb, None);
    }

    #[tokio::test]
    async fn test_slow_backend_does_not_block_snapshot_or_fast_backend() {
        let b_fast = spec("fast", "127.0.0.1", 11311, "studio1", Some(256.0));
        let b_slow = spec("slow", "127.0.0.1", 11312, "studio2", Some(256.0));

        let fetcher: FetcherFn = Arc::new(|b, _| {
            let name = b.name.clone();
            Box::pin(async move {
                if name == "slow" {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    return (true, Some(json!({"gauges": {"requests_running": 0}})), String::new());
                }
                let payload = json!({
                    "gauges": {
                        "requests_running": 1,
                        "requests_prefilling": 0,
                        "memory_mb": 32768.0,
                        "gpu_utilization_pct": 20.0,
                    }
                });
                (true, Some(payload), String::new())
            })
        });

        let sampler = BackendSampler::new_with_hooks(
            vec![b_fast, b_slow],
            None,
            0.1,
            10,
            fetcher,
            Arc::new(unix_now_s),
        );

        let t0 = tokio::time::Instant::now();
        sampler.sample_once().await;
        let elapsed = t0.elapsed();
        assert!(elapsed < Duration::from_millis(500), "elapsed was {elapsed:?}");

        let t1 = tokio::time::Instant::now();
        let snap = sampler.snapshot();
        assert!(t1.elapsed() < Duration::from_millis(50));

        assert_eq!(snap["backends"]["fast"]["ok"], json!(true));
        assert_eq!(snap["backends"]["fast"]["latest"]["memory_gb"], json!(32.0));
        assert_eq!(snap["backends"]["slow"]["ok"], json!(false));
        assert_eq!(snap["backends"]["slow"]["note"], json!("timeout"));
        assert!(sampler.raw_progress("fast").is_some());
        assert!(sampler.raw_progress("slow").is_none());
    }

    async fn run_duplex_http(
        status_line: &str,
        body: &str,
        api_key: Option<&str>,
    ) -> ((bool, Option<Value>, String), String) {
        let (client_io, mut server_io) = tokio::io::duplex(8192);
        let status_line = status_line.to_string();
        let body = body.to_string();
        let srv = tokio::spawn(async move {
            let mut req_buf = vec![0_u8; 4096];
            let mut read_total = 0;
            loop {
                let n = server_io.read(&mut req_buf[read_total..]).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                read_total += n;
                if req_buf[..read_total].windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let req_text = String::from_utf8_lossy(&req_buf[..read_total]).to_string();
            let resp = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = server_io.write_all(resp.as_bytes()).await;
            let _ = server_io.shutdown().await;
            req_text
        });

        let res = http_fetch_metrics_io(client_io, "127.0.0.1:11311", api_key).await;
        let captured_req = srv.await.unwrap();
        (res, captured_req)
    }

    #[tokio::test]
    async fn test_http_fetch_metrics_io_auth_and_errors() {
        let ok_body = json!({
            "gauges": {
                "requests_running": 1,
                "generation_tokens_live": 10,
                "memory_mb": 16384.0,
                "gpu_utilization_pct": 33.0,
            }
        })
        .to_string();
        let ((ok, payload, note), req) =
            run_duplex_http("200 OK", &ok_body, Some("secret-token")).await;
        assert!(ok, "unexpected failure: {note}");
        assert!(payload.is_some());
        assert_eq!(note, "");
        assert!(req.starts_with("GET /metrics.json HTTP/1.1\r\n"));
        assert!(req.to_ascii_lowercase().contains("authorization: bearer secret-token"));
        assert!(req.to_ascii_lowercase().contains("connection: close"));

        let ((ok_500, payload_500, note_500), _) =
            run_duplex_http("500 Internal Server Error", "", None).await;
        assert!(!ok_500);
        assert!(payload_500.is_none());
        assert_eq!(note_500, "/metrics.json answered 500");

        let ((ok_502, _, note_502), _) =
            run_duplex_http("502 Bad Gateway", "", None).await;
        assert!(!ok_502);
        assert_eq!(note_502, "server unreachable");

        let ((ok_bad_json, _, note_bad_json), _) =
            run_duplex_http("200 OK", "{not-json", None).await;
        assert!(!ok_bad_json);
        assert_eq!(note_bad_json, "invalid json");

        let mut https_spec = spec("S1", "127.0.0.1", 11311, "studio1", Some(128.0));
        https_spec.scheme = "https".to_string();
        let (ok_https, _, note_https) = http_fetch_metrics(&https_spec, None).await;
        assert!(!ok_https);
        assert_eq!(note_https, "https not supported");
    }

    #[tokio::test]
    async fn test_background_polling_lifecycle_and_error_recovery() {
        let status_code = Arc::new(AtomicU64::new(200));
        let status_clone = Arc::clone(&status_code);
        let live = Arc::new(AtomicU64::new(0));
        let live_clone = Arc::clone(&live);
        let saw_auth = Arc::new(AtomicBool::new(false));
        let saw_auth_clone = Arc::clone(&saw_auth);

        let fetcher: FetcherFn = Arc::new(move |_b, api_key| {
            let st = status_clone.load(AtomicOrdering::SeqCst);
            let cur_live = live_clone.fetch_add(10, AtomicOrdering::SeqCst) + 10;
            if api_key == Some("secret-token") {
                saw_auth_clone.store(true, AtomicOrdering::SeqCst);
            }
            Box::pin(async move {
                if st != 200 {
                    return (false, None, format!("/metrics.json answered {st}"));
                }
                let payload = json!({
                    "gauges": {
                        "requests_running": 1,
                        "generation_tokens_live": cur_live,
                        "memory_mb": 16384.0,
                        "gpu_utilization_pct": 33.0,
                    },
                    "counters": {},
                    "histograms": {},
                });
                (true, Some(payload), String::new())
            })
        });

        let b = spec("S1", "127.0.0.1", 11311, "studio1", Some(128.0));
        let sampler = BackendSampler::new_with_hooks(
            vec![b],
            Some("secret-token".to_string()),
            0.05,
            20,
            fetcher,
            Arc::new(unix_now_s),
        );
        let (tx, rx) = tokio::sync::watch::channel(false);
        let handle = sampler.start(rx);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let snap = sampler.snapshot();
            let s1 = &snap["backends"]["S1"];
            if s1["ok"] == json!(true)
                && s1["series"]["t"].as_array().is_some_and(|a| a.len() >= 2)
            {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "timed out waiting for 200 samples");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(saw_auth.load(AtomicOrdering::SeqCst));
        let snap = sampler.snapshot();
        assert_eq!(snap["backends"]["S1"]["latest"]["memory_gb"], json!(16.0));
        assert!(sampler.raw_progress("S1").is_some());

        status_code.store(500, AtomicOrdering::SeqCst);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let snap = sampler.snapshot();
            let s1 = &snap["backends"]["S1"];
            if s1["ok"] == json!(false) {
                assert!(s1["note"].as_str().unwrap_or("").contains("500"));
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "timed out waiting for 500 failure");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(sampler.raw_progress("S1").is_none());

        let _ = tx.send(true);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn props_auto_detects_missing_hardware_without_overwriting_explicit_config() {
        let fetcher: FetcherFn = Arc::new(|_b, _key| {
            Box::pin(async move {
                (
                    true,
                    Some(json!({"gauges": {"requests_running": 0}, "counters": {}})),
                    String::new(),
                )
            })
        });
        let props_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pc_cl = Arc::clone(&props_calls);
        let props_fetcher: PropsFetcherFn = Arc::new(move |_b, _key| {
            pc_cl.fetch_add(1, AtomicOrdering::SeqCst);
            Box::pin(async move {
                Some(json!({
                    "memory": {"total_bytes": 137_438_953_472_u64},
                    "hardware": {"chip": "Apple M5 Max", "cpu_cores": 18, "gpu_cores": 40}
                }))
            })
        });
        let auto_spec = spec("N1", "10.0.0.10", 11311, "mac1", None);
        let mut pinned_spec = spec("N2", "10.0.0.11", 11312, "mac2", Some(512.0));
        pinned_spec.chip = Some("M5 Ultra".to_string());
        pinned_spec.cpu_cores = Some(30);
        pinned_spec.gpu_cores = Some(64);

        let sampler = BackendSampler::new_with_all_hooks(
            vec![auto_spec, pinned_spec],
            None,
            1.0,
            10,
            fetcher,
            Some(props_fetcher),
            None,
            Arc::new(|| 1000.0),
            false,
        );
        sampler.sample_once().await;
        // Second sample must NOT re-fetch /props once cached.
        sampler.sample_once().await;
        assert_eq!(props_calls.load(AtomicOrdering::SeqCst), 1);

        let snap = sampler.snapshot();
        assert_eq!(snap["backends"]["N1"]["mem_total_gb"], json!(128.0));
        assert_eq!(snap["backends"]["N1"]["chip"], json!("M5 Max"));
        assert_eq!(snap["backends"]["N1"]["cpu_cores"], json!(18));
        assert_eq!(snap["backends"]["N1"]["gpu_cores"], json!(40));

        // Explicit config stays untouched.
        assert_eq!(snap["backends"]["N2"]["mem_total_gb"], json!(512.0));
        assert_eq!(snap["backends"]["N2"]["chip"], json!("M5 Ultra"));
        assert_eq!(snap["backends"]["N2"]["cpu_cores"], json!(30));
        assert_eq!(snap["backends"]["N2"]["gpu_cores"], json!(64));
    }

    #[tokio::test]
    async fn sampler_extracts_model_from_v1_models_props_and_live_sessions_and_refreshes_on_restart() {
        let now = Arc::new(Mutex::new(1000.0_f64));
        let now_cl = Arc::clone(&now);
        let clock: ClockFn = Arc::new(move || *now_cl.lock().unwrap());

        let start_time = Arc::new(Mutex::new(100.0_f64));
        let st_cl = Arc::clone(&start_time);
        let session_model = Arc::new(Mutex::new(Option::<String>::None));
        let sm_cl = Arc::clone(&session_model);

        let fetcher: FetcherFn = Arc::new(move |_b, _key| {
            let st = *st_cl.lock().unwrap();
            let sm = sm_cl.lock().unwrap().clone();
            Box::pin(async move {
                let sessions = match sm {
                    Some(m) => json!([{
                        "model": m,
                        "phase": "decode",
                        "context_tokens": 2048,
                        "cached_tokens": 1024,
                        "generated_tokens": 64
                    }]),
                    None => json!([]),
                };
                (
                    true,
                    Some(json!({
                        "gauges": {
                            "process_start_time_seconds": st,
                            "requests_running": if sessions.as_array().unwrap().is_empty() { 0 } else { 1 }
                        },
                        "counters": {},
                        "sessions": sessions
                    })),
                    String::new(),
                )
            })
        });

        let models_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mc_cl = Arc::clone(&models_calls);
        let models_payload = Arc::new(Mutex::new(Some(json!({
            "object": "list",
            "data": [
                {"id": "unloaded-model", "loaded": false, "state": "unloaded"},
                {"id": "DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw", "loaded": true, "state": "ready"}
            ]
        }))));
        let mp_cl = Arc::clone(&models_payload);
        let models_fetcher: PropsFetcherFn = Arc::new(move |b, _key| {
            mc_cl.fetch_add(1, AtomicOrdering::SeqCst);
            let name = b.name.clone();
            let payload = mp_cl.lock().unwrap().clone();
            Box::pin(async move {
                if name == "S1" { payload } else { None }
            })
        });

        let props_fetcher: PropsFetcherFn = Arc::new(move |_b, _key| {
            Box::pin(async move {
                Some(json!({
                    "default_generation_settings": {"model": "deepseek_v41"}
                }))
            })
        });

        let mut s1_spec = spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0));
        s1_spec.chip = Some("M5 Ultra".to_string());
        s1_spec.cpu_cores = Some(30);
        s1_spec.gpu_cores = Some(64);
        let mut s2_spec = spec("S2", "127.0.0.1", 11312, "studio2", Some(256.0));
        s2_spec.chip = Some("M5 Ultra".to_string());
        s2_spec.cpu_cores = Some(30);
        s2_spec.gpu_cores = Some(64);

        let sampler = BackendSampler::new_with_all_hooks(
            vec![s1_spec, s2_spec],
            None,
            1.0,
            10,
            fetcher,
            Some(props_fetcher),
            Some(models_fetcher),
            clock,
            false,
        );

        // First sample: S1 gets loaded model from /v1/models; S2 falls back to /props.
        sampler.sample_once().await;
        let snap = sampler.snapshot();
        assert_eq!(
            snap["backends"]["S1"]["model"],
            json!("DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw")
        );
        assert_eq!(snap["backends"]["S2"]["model"], json!("deepseek_v41"));
        assert_eq!(models_calls.load(AtomicOrdering::SeqCst), 2);

        // Second sample 1s later must NOT re-fetch /v1/models (TTL 60s).
        *now.lock().unwrap() = 1001.0;
        sampler.sample_once().await;
        assert_eq!(models_calls.load(AtomicOrdering::SeqCst), 2);

        // Active session with a model updates session summary + backend model immediately.
        *now.lock().unwrap() = 1002.0;
        *session_model.lock().unwrap() = Some("qwen3-coder-next".to_string());
        sampler.sample_once().await;
        let snap = sampler.snapshot();
        assert_eq!(snap["backends"]["S1"]["sessions"][0]["model"], json!("qwen3-coder-next"));
        assert_eq!(snap["backends"]["S1"]["model"], json!("qwen3-coder-next"));

        // Backend restart clears old model and re-fetches /v1/models.
        *now.lock().unwrap() = 1003.0;
        *session_model.lock().unwrap() = None;
        *start_time.lock().unwrap() = 200.0;
        *models_payload.lock().unwrap() = Some(json!({
            "object": "list",
            "data": [{"id": "reloaded-model-v2", "loaded": true, "state": "ready"}]
        }));
        sampler.sample_once().await;
        let snap = sampler.snapshot();
        assert_eq!(snap["backends"]["S1"]["model"], json!("reloaded-model-v2"));
        assert_eq!(snap["backends"]["S2"]["model"], json!("deepseek_v41"));
        assert_eq!(models_calls.load(AtomicOrdering::SeqCst), 4);
    }

    #[tokio::test]
    async fn sampler_passes_through_optional_session_telemetry_without_inventing_missing_fields() {
        let now = Arc::new(Mutex::new(2000.0_f64));
        let now_c = Arc::clone(&now);
        let clock: ClockFn = Arc::new(move || *now_c.lock().unwrap());
        let fetcher: FetcherFn = Arc::new(move |b, _key| {
            let name = b.name.clone();
            Box::pin(async move {
                if name == "S1" {
                    (
                        true,
                        Some(json!({
                            "max_context": 1000000,
                            "gauges": {"requests_running": 2, "requests_waiting": 0, "requests_prefilling": 0},
                            "counters": {},
                            "histograms": {},
                            "sessions": [
                                {
                                    "id": 1675,
                                    "router_id": "req-abc",
                                    "model": "DeepSeek-V4.1-Flash",
                                    "phase": "decode",
                                    "context_tokens": 215513,
                                    "cached_tokens": 212167,
                                    "generated_tokens": 2853,
                                    "max_tokens": 256000,
                                    "elapsed_s": 110.0,
                                    "speed_tps": 32.54,
                                    "memory_mib": 484.3,
                                    "client": "claude-cli"
                                },
                                {
                                    "phase": "prefill",
                                    "context_tokens": 8000,
                                    "cached_tokens": 4000,
                                    "generated_tokens": 0,
                                    "client": ""
                                }
                            ]
                        })),
                        String::new(),
                    )
                } else {
                    (true, Some(json!({"gauges": {}, "counters": {}, "histograms": {}, "sessions": []})), String::new())
                }
            })
        });

        let sampler = BackendSampler::new_with_hooks(
            vec![spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0))],
            None,
            1.0,
            10,
            fetcher,
            clock,
        );
        sampler.sample_once().await;
        let snap = sampler.snapshot();
        let s1 = &snap["backends"]["S1"];
        assert_eq!(s1["max_context"], json!(1000000));
        let sess0 = &s1["sessions"][0];
        assert_eq!(sess0["id"], json!("1675"));
        assert_eq!(sess0["router_id"], json!("req-abc"));
        assert_eq!(sess0["max_tokens"], json!(256000));
        assert_eq!(sess0["elapsed_s"], json!(110.0));
        assert_eq!(sess0["speed_tps"], json!(32.5));
        assert_eq!(
            sess0["memory_bytes"].as_u64(),
            Some((484.3_f64 * 1024.0 * 1024.0).round() as u64)
        );

        let sess1 = &s1["sessions"][1];
        assert!(sess1.get("memory_bytes").is_none());
        assert!(sess1.get("speed_tps").is_none());
        assert!(sess1.get("id").is_none());
    }

    #[tokio::test]
    async fn sampler_records_subsecond_prefill_burst_into_series_and_latest_last() {
        let now_bits = Arc::new(AtomicU64::new(100.0_f64.to_bits()));
        let now_clone = Arc::clone(&now_bits);
        let clock: ClockFn = Arc::new(move || f64::from_bits(now_clone.load(AtomicOrdering::SeqCst)));

        let tick = Arc::new(AtomicU64::new(0));
        let tick_c = Arc::clone(&tick);
        let fetcher: FetcherFn = Arc::new(move |_spec, _api_key| {
            let n = tick_c.fetch_add(1, AtomicOrdering::SeqCst);
            Box::pin(async move {
                // Tick 0: baseline (0 prefills). Tick 1: sub-second prefill completed between polls
                // (requests_prefilling=0, prefill_tokens_live=0, but total jumped +2000 in 0.5s = 4000 tok/s).
                // Tick 2: quiet again (no new prefill).
                let payload = match n {
                    0 => rates_metrics(10.0, 0, 0, 1, 0, 100, 10000, 2.0, 3.0),
                    1 => rates_metrics(10.0, 50, 0, 1, 0, 150, 12000, 2.5, 3.5),
                    _ => rates_metrics(10.0, 100, 0, 1, 0, 150, 12000, 2.5, 3.5),
                };
                (true, Some(payload), String::new())
            })
        });

        let sampler = BackendSampler::new_with_hooks(
            vec![spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0))],
            None,
            1.0,
            10,
            fetcher,
            clock,
        );

        sampler.sample_once().await;
        now_bits.store(101.0_f64.to_bits(), AtomicOrdering::SeqCst);
        sampler.sample_once().await;

        let snap1 = sampler.snapshot();
        let s1 = &snap1["backends"]["S1"];
        assert_eq!(s1["latest"]["prefill_tps"], json!(0.0));
        assert_eq!(s1["latest"]["prefill_last"], json!(4000.0));
        assert_eq!(s1["latest"]["prefill_last_age"], json!(0.0));
        assert_eq!(s1["series"]["prefill_tps"], json!([0.0, 4000.0]));

        now_bits.store(102.0_f64.to_bits(), AtomicOrdering::SeqCst);
        sampler.sample_once().await;

        let snap2 = sampler.snapshot();
        let s1_2 = &snap2["backends"]["S1"];
        assert_eq!(s1_2["latest"]["prefill_last"], json!(4000.0));
        assert_eq!(s1_2["latest"]["prefill_last_age"], json!(1.0));
        assert_eq!(s1_2["series"]["prefill_tps"], json!([0.0, 4000.0, 0.0]));
    }
}
