//! 1 Hz backend /metrics.json sampler, live-gauge Rates, 5m windows, and raw watchdog progress (owned by V2-U4).

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use http::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::types::{BackendSpec, NodeMetrics, RawProgressCounters, SamplerApi, unix_now_s};
use crate::util::{
    HttpRawErr, HttpRawReq, HttpRawResp, join_all, lock_unpoisoned as lock, round_dp,
};

/// Live-rate sliding window duration in seconds (matches `pixoticker/board/agent.py`).
pub const WINDOW_S: f64 = 8.0;

/// Rolling 5-minute window duration in seconds for TTFT quantiles and cache hit rate.
pub const WINDOW_5M_S: f64 = 300.0;

const MAX_METRICS_BODY_BYTES: usize = 16 * 1024 * 1024;
const MAX_PROPS_BODY_BYTES: usize = 512 * 1024;
const MODELS_REFRESH_S: f64 = 60.0;
/// Wait before asking `/props` or `/v1/models` again after a failed or empty answer.
const METADATA_RETRY_S: f64 = 60.0;

const TTFT_HIST_KEYS: &[&str] = &[
    "time_to_first_token_ms",
    "ttft_ms",
    "time_to_first_token_seconds",
    "ttft_seconds",
];

/// Clock function type for deterministic unit testing.
type ClockFn = Arc<dyn Fn() -> f64 + Send + Sync>;

type Fetched = (bool, Option<Value>, String);

/// Fetcher function type for deterministic unit testing.
type FetchFuture<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Fetched> + Send + 'a>>;
type FetcherFn = Arc<dyn for<'a> Fn(&'a BackendSpec, Option<&'a str>) -> FetchFuture<'a> + Send + Sync>;
type PropsFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Option<Value>> + Send + 'a>>;
type PropsFetcherFn =
    Arc<dyn for<'a> Fn(&'a BackendSpec, Option<&'a str>) -> PropsFuture<'a> + Send + Sync>;

fn clean_model_name(raw: Option<&str>) -> Option<String> {
    let cleaned: String = raw?.trim().chars().filter(|c| !c.is_control()).take(128).collect();
    (!cleaned.is_empty()).then_some(cleaned)
}

fn extract_model_from_models_json(val: &Value) -> Option<String> {
    let data = val.get("data").and_then(Value::as_array)?;
    let id = |item: &Value| clean_model_name(item.get("id").and_then(Value::as_str));
    let is_loaded = |item: &&Value| {
        item["loaded"] == true
            || item["state"].as_str().is_some_and(|s| s.eq_ignore_ascii_case("ready"))
    };
    data.iter()
        .filter(is_loaded)
        .find_map(id)
        .or_else(|| data.iter().find_map(id))
}

fn extract_model_from_props_json(val: &Value) -> Option<String> {
    clean_model_name(
        val.pointer("/default_generation_settings/model")
            .and_then(Value::as_str)
            .or_else(|| val.get("model_alias").and_then(Value::as_str))
            .or_else(|| val.get("model").and_then(Value::as_str)),
    )
}

fn json_num(val: Option<&Value>) -> Option<f64> {
    val.and_then(Value::as_f64).filter(|f| f.is_finite())
}

fn json_opt_i64(val: Option<&Value>) -> Option<i64> {
    json_num(val)
        .map(f64::trunc)
        .filter(|t| *t >= i64::MIN as f64 && *t <= i64::MAX as f64)
        .map(|t| t as i64)
}

fn json_opt_strict_i64(val: Option<&Value>) -> Option<i64> {
    val.and_then(|v| {
        if let Some(i) = v.as_i64() {
            return Some(i);
        }
        if v.is_u64() {
            return None;
        }
        v.as_f64()
            .filter(|f| {
                f.is_finite()
                    && f.fract() == 0.0
                    && *f >= i64::MIN as f64
                    && *f < 9_223_372_036_854_775_808.0
            })
            .map(|f| f as i64)
    })
}

fn json_int_or_zero(val: Option<&Value>) -> i64 {
    json_opt_i64(val).unwrap_or(0)
}

/// [`round_dp`] that never yields `-0.0`.
fn rounded(val: f64, dp: i32) -> f64 {
    round_dp(val, dp) + 0.0
}

fn obj_num(obj: Option<&Map<String, Value>>, key: &str) -> Option<f64> {
    json_num(obj.and_then(|m| m.get(key)))
}

fn hist_num(histograms: Option<&Map<String, Value>>, key: &str, field: &str) -> Option<f64> {
    json_num(histograms.and_then(|h| h.get(key)).and_then(|o| o.get(field)))
}

/// Ordered `f64` wrapper for histogram bucket `le` boundaries (never NaN; supports `+Inf`).
#[derive(Debug, Clone, Copy)]
struct BucketLe(f64);

impl PartialEq for BucketLe {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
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

type Buckets = BTreeMap<BucketLe, f64>;

fn parse_le(raw: &Value, scale_ms: f64) -> Option<f64> {
    let le: f64 = match raw {
        Value::Null => return Some(f64::INFINITY),
        Value::String(s) => s.trim().parse().ok()?,
        Value::Number(n) => n.as_f64()?,
        _ => return None,
    };
    if le == f64::INFINITY {
        return Some(le);
    }
    le.is_finite().then_some(le * scale_ms)
}

fn parse_buckets(raw: Option<&Value>, scale_ms: f64) -> Buckets {
    let pairs: Vec<(Option<f64>, Option<f64>)> = match raw {
        Some(Value::Object(map)) => map
            .iter()
            .map(|(le, n)| (parse_le(&json!(le), scale_ms), json_num(Some(n))))
            .collect(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| match item {
                Value::Object(obj) => (
                    obj.get("le").and_then(|v| parse_le(v, scale_ms)),
                    json_num(obj.get("count")),
                ),
                Value::Array(pair) if pair.len() >= 2 => {
                    (parse_le(&pair[0], scale_ms), json_num(Some(&pair[1])))
                }
                _ => (None, None),
            })
            .collect(),
        _ => Vec::new(),
    };
    pairs
        .into_iter()
        .filter_map(|(le, n)| Some((BucketLe(le?), n?)))
        .collect()
}

/// Buckets, count and sum of the first TTFT histogram that carries any of them.
fn parse_ttft_histogram(
    histograms: Option<&Map<String, Value>>,
) -> (Buckets, Option<f64>, Option<f64>) {
    let inf = BucketLe(f64::INFINITY);
    for &key in TTFT_HIST_KEYS {
        let Some(h) = histograms.and_then(|m| m.get(key)).and_then(Value::as_object) else {
            continue;
        };
        let scale_ms = if key.ends_with("_seconds") { 1000.0 } else { 1.0 };
        let mut buckets = parse_buckets(h.get("buckets"), scale_ms);
        let sum = json_num(h.get("sum"));
        let count = json_num(h.get("count")).or_else(|| buckets.get(&inf).copied());
        if let Some(c) = count.filter(|_| !buckets.is_empty()) {
            buckets.entry(inf).or_insert(c);
        }
        if !buckets.is_empty() || count.is_some() || sum.is_some() {
            return (buckets, count, sum);
        }
    }
    Default::default()
}

fn histogram_quantile(base: &Window5mSample, cur: &Window5mSample, q: f64) -> Option<f64> {
    let (base_b, cur_b) = (&base.ttft_buckets, &cur.ttft_buckets);
    if base_b.is_empty() || cur_b.is_empty() {
        return None;
    }
    let deltas: Vec<(f64, f64)> = cur_b
        .iter()
        .map(|(le, &v)| (le.0, (v - base_b.get(le).copied().unwrap_or(0.0)).max(0.0)))
        .collect();

    let inf = BucketLe(f64::INFINITY);
    let total = match (
        cur_b.get(&inf).copied(),
        base_b.get(&inf).copied(),
        cur.ttft_count,
        base.ttft_count,
    ) {
        (Some(c), Some(b), ..) | (_, _, Some(c), Some(b)) => (c - b).max(0.0),
        _ => deltas.iter().fold(0.0, |max, &(_, c)| f64::max(max, c)),
    };
    if total <= 0.0 {
        return None;
    }

    let target = q * total;
    let (mut prev_le, mut prev_c) = (0.0, 0.0);
    for (le, c) in deltas {
        if c >= target {
            if le.is_infinite() {
                return (prev_le > 0.0 || prev_c > 0.0).then(|| rounded(prev_le, 2));
            }
            let bucket_count = c - prev_c;
            if bucket_count <= 0.0 {
                return Some(rounded(le, 2));
            }
            let frac = (target - prev_c) / bucket_count;
            return Some(rounded(prev_le + (le - prev_le) * frac, 2));
        }
        if !le.is_infinite() {
            prev_le = le;
        }
        prev_c = c;
    }
    (prev_le > 0.0).then(|| rounded(prev_le, 2))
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
}

impl RateSample {
    /// Whether the backend reported live rates, i.e. it is serving requests.
    pub fn serving(&self) -> bool {
        self.dec.is_some()
    }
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
    /// Last non-zero completed `(tokens/s, observed at)`.
    last_dec: Option<(f64, f64)>,
    last_pre: Option<(f64, f64)>,
}

impl Rates {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&mut self, metrics: Option<&Value>, now: f64) -> RateSample {
        let Some(m) = metrics else {
            self.prev = None;
            self.window.clear();
            return self.sample(now, None, None, None);
        };

        let g = m.get("gauges").and_then(Value::as_object);
        let c = m.get("counters").and_then(Value::as_object);
        let h = m.get("histograms").and_then(Value::as_object);
        let gauge = |key| obj_num(g, key).unwrap_or(0.0);

        let cur = RatePoint {
            t: now,
            start: obj_num(g, "process_start_time_seconds"),
            gen: gauge("generation_tokens_live"),
            pl: uncached_prefill_live(m, gauge("prefill_tokens_live")),
            gen_total: obj_num(c, "generation_tokens_total").unwrap_or(0.0),
            pre_total: obj_num(c, "prefill_tokens_total").unwrap_or(0.0),
            dec_s: hist_num(h, "decode_time_seconds", "sum").unwrap_or(0.0),
            pre_s: hist_num(h, "prefill_time_seconds", "sum").unwrap_or(0.0),
        };

        let prev = self.prev.replace(cur.clone());
        if prev.as_ref().is_some_and(|p| p.start != cur.start) {
            self.window.clear();
        }

        if gauge("requests_running") + gauge("requests_prefilling") != 0.0 {
            self.window.push(cur.clone());
            self.window.retain(|s| now - s.t <= WINDOW_S);
        } else {
            self.window.clear();
        }

        if let Some(p) = prev.filter(|p| p.start == cur.start) {
            let completed = |last: &mut Option<(f64, f64)>, dn: f64, dt: f64| {
                let rate = if dt > 0.0 && dn > 0.0 { rounded(dn / dt, 1) } else { 0.0 };
                if rate != 0.0 {
                    *last = Some((rate, now));
                }
            };
            completed(&mut self.last_dec, cur.gen_total - p.gen_total, cur.dec_s - p.dec_s);
            completed(&mut self.last_pre, cur.pre_total - p.pre_total, cur.pre_s - p.pre_s);
        }

        let pre = if obj_num(g, "requests_prefilling") == Some(0.0) {
            0.0
        } else {
            self.rate(|s| s.pl)
        };
        let running = json_opt_i64(g.and_then(|o| o.get("requests_running")));
        self.sample(now, Some(self.rate(|s| s.gen)), Some(pre), running)
    }

    /// Live rates (`None` when not serving) joined with the last completed rates and their ages.
    fn sample(
        &self,
        now: f64,
        dec: Option<f64>,
        pre: Option<f64>,
        running: Option<i64>,
    ) -> RateSample {
        let age = |last: Option<(f64, f64)>| last.map(|(_, at)| rounded((now - at).max(0.0), 1));
        RateSample {
            dec,
            pre,
            dec_last: self.last_dec.map(|(rate, _)| rate),
            pre_last: self.last_pre.map(|(rate, _)| rate),
            dec_last_age: age(self.last_dec),
            pre_last_age: age(self.last_pre),
            running,
        }
    }

    fn rate(&self, field: fn(&RatePoint) -> f64) -> f64 {
        let span = match self.window.as_slice() {
            [first, .., last] => last.t - first.t,
            _ => 0.0,
        };
        if span <= 0.0 {
            return 0.0;
        }
        let grown: f64 = self
            .window
            .windows(2)
            .map(|pair| (field(&pair[1]) - field(&pair[0])).max(0.0))
            .sum();
        rounded(grown / span, 1)
    }
}

/// Uncached live prefill tokens processed so cache restores do not inflate `prefill_tps`.
///
/// `sushi` reports cumulative cursor progress (including restored cached tokens) in both
/// `gauges.prefill_tokens_live` and `sessions[].prefill.processed`. When prefilling sessions are
/// present, prefer `sum(max(0, prefill.processed - prefill.cache))` (invariant even if a backend
/// already subtracts cache from the gauge), falling back to `max(0, gauge_pl - sum(cached_tokens))`
/// when only top-level `cached_tokens` is reported.
fn uncached_prefill_live(m: &Value, gauge_pl: f64) -> f64 {
    let Some(sessions) = m.get("sessions").and_then(Value::as_array) else {
        return gauge_pl;
    };
    let req_prefilling = obj_num(m.get("gauges").and_then(Value::as_object), "requests_prefilling")
        .unwrap_or(0.0);
    let mut prefill_count = 0usize;
    let mut all_have_prefill_obj = true;
    let mut uncached_from_sessions = 0.0_f64;
    let mut cached_sum = 0.0_f64;
    for s in sessions.iter().filter_map(Value::as_object) {
        if !s
            .get("phase")
            .and_then(Value::as_str)
            .is_some_and(|p| p.eq_ignore_ascii_case("prefill"))
        {
            continue;
        }
        prefill_count += 1;
        let pre = s.get("prefill").and_then(Value::as_object);
        let pre_cache = pre.and_then(|p| obj_num(Some(p), "cache")).unwrap_or(0.0).max(0.0);
        let top_cache = obj_num(Some(s), "cached_tokens").unwrap_or(0.0).max(0.0);
        let cache = pre_cache.max(top_cache);
        cached_sum += cache;
        if let Some(processed) = pre.and_then(|p| obj_num(Some(p), "processed")) {
            uncached_from_sessions += (processed - cache).max(0.0);
        } else {
            all_have_prefill_obj = false;
        }
    }
    if prefill_count == 0 {
        return gauge_pl;
    }
    if all_have_prefill_obj && (prefill_count as f64) >= req_prefilling {
        uncached_from_sessions
    } else {
        (gauge_pl - cached_sum).max(uncached_from_sessions)
    }
}

/// Monotonic values of one read; any of them falling means the backend restarted.
#[derive(Debug, Clone)]
struct CumulativeSnapshot {
    start: Option<f64>,
    counters: BTreeMap<String, f64>,
    hist_totals: [Option<f64>; 6],
    ttft_buckets: Buckets,
}

impl CumulativeSnapshot {
    fn restarted_since(&self, prev: &Self) -> bool {
        let fell = |(cur, prev): (&Option<f64>, &Option<f64>)| {
            matches!((cur, prev), (Some(c), Some(p)) if c < p)
        };
        prev.start != self.start
            || self
                .counters
                .iter()
                .any(|(k, v)| prev.counters.get(k).is_some_and(|p| v < p))
            || self.hist_totals.iter().zip(&prev.hist_totals).any(fell)
            || self
                .ttft_buckets
                .iter()
                .any(|(le, v)| prev.ttft_buckets.get(le).is_some_and(|p| v < p))
    }
}

#[derive(Debug, Clone)]
struct Window5mSample {
    t: f64,
    requests: Option<f64>,
    hits: Option<f64>,
    queries: Option<f64>,
    ttft_buckets: Buckets,
    ttft_count: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize)]
struct Window5mSummary {
    ttft_p50_ms: Option<f64>,
    ttft_p90_ms: Option<f64>,
    cache_hit_rate: Option<f64>,
    requests: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
struct LatestMetrics {
    decode_tps: Option<f64>,
    prefill_tps: Option<f64>,
    running: i64,
    waiting: i64,
    prefilling: i64,
    memory_gb: Option<f64>,
    gpu_pct: Option<f64>,
    ttft_p50_ms: Option<f64>,
    ttft_p90_ms: Option<f64>,
    cache_hit_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prefill_tokens_live: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prefill_tokens_expected: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prefill_last: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prefill_last_age: Option<f64>,
}

fn push_capped<T>(queue: &mut VecDeque<T>, cap: usize, value: T) {
    if queue.len() >= cap {
        queue.pop_front();
    }
    queue.push_back(value);
}

#[derive(Debug, Clone, Default, Serialize)]
struct SeriesRing {
    #[serde(skip)]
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
    fn push(&mut self, now: f64, latest: &LatestMetrics, prefill_tps: Option<f64>) {
        let cap = self.cap;
        push_capped(&mut self.t, cap, now);
        push_capped(&mut self.decode_tps, cap, latest.decode_tps);
        push_capped(&mut self.prefill_tps, cap, prefill_tps);
        push_capped(&mut self.running, cap, latest.running);
        push_capped(&mut self.waiting, cap, latest.waiting);
        push_capped(&mut self.memory_gb, cap, latest.memory_gb);
        push_capped(&mut self.gpu_pct, cap, latest.gpu_pct);
    }
}

fn clean_session_id(val: Option<&Value>) -> Option<String> {
    match val? {
        Value::String(s) => Some(s.trim())
            .filter(|t| !t.is_empty())
            .map(|t| t.chars().filter(|c| !c.is_control()).take(64).collect()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn positive_i64(val: Option<&Value>) -> Option<i64> {
    json_num(val).filter(|n| *n > 0.0).map(|n| n.round() as i64)
}

fn non_neg_f64(val: Option<&Value>) -> Option<f64> {
    json_num(val).filter(|n| *n >= 0.0)
}

/// Value of the first of `keys` present in `obj`.
fn first_of<'a>(obj: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().find_map(|k| obj.get(*k))
}

fn extract_session_memory_bytes(sobj: &Map<String, Value>) -> Option<u64> {
    let num = |keys: &[&str]| non_neg_f64(first_of(sobj, keys));
    num(&["memory_bytes", "state_bytes", "kv_bytes", "kv_cache_bytes"])
        .or_else(|| {
            num(&["memory_mib", "memory_mb", "kv_mib", "kv_mb", "kv_cache_mb"])
                .map(|mb| mb * 1024.0 * 1024.0)
        })
        .map(|bytes| bytes.round() as u64)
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

impl SessionSummary {
    fn parse(sobj: &Map<String, Value>) -> Self {
        let get = |keys: &[&str]| first_of(sobj, keys);
        let text = |key| sobj.get(key).and_then(Value::as_str);
        let int = |key| json_int_or_zero(sobj.get(key));
        Self {
            id: clean_session_id(get(&["id", "request_id"])),
            router_id: clean_session_id(sobj.get("router_id")),
            model: clean_model_name(text("model")),
            phase: text("phase").unwrap_or("").to_string(),
            context_tokens: int("context_tokens"),
            cached_tokens: int("cached_tokens"),
            generated_tokens: int("generated_tokens"),
            max_context: positive_i64(get(&[
                "max_context",
                "max_context_tokens",
                "context_length",
                "context_window",
            ])),
            max_tokens: positive_i64(get(&["max_tokens", "max_completion_tokens"])),
            elapsed_s: non_neg_f64(get(&["elapsed_s", "elapsed_seconds"])).or_else(|| {
                non_neg_f64(sobj.get("elapsed_ms")).map(|ms| (ms / 100.0).round() / 10.0)
            }),
            speed_tps: non_neg_f64(get(&["speed_tps", "decode_tps", "gen_tps", "tok_per_s"]))
                .map(|v| round_dp(v, 1)),
            memory_bytes: extract_session_memory_bytes(sobj),
            prefill_done: non_neg_f64(get(&[
                "prefill_done",
                "prefilled_tokens",
                "prefill_tokens_done",
                "prefill_tokens_live",
            ]))
            .map(|v| v.round() as i64),
            prefill_total: positive_i64(get(&[
                "prefill_total",
                "prefill_tokens_expected",
                "prefill_tokens_total",
                "uncached_tokens",
            ])),
            client: text("client").unwrap_or("").to_string(),
        }
    }
}

fn clean_raw_fallback_id(val: Option<&Value>) -> Option<String> {
    match val? {
        Value::String(s) => {
            let t = s.trim();
            (!t.is_empty() && t.len() <= 256 && !t.chars().any(char::is_control))
                .then(|| format!("req:{t}"))
        }
        Value::Number(n) => Some(format!("req:{n}")),
        _ => None,
    }
}

/// Raw single-session fields captured during a `/metrics.json` poll for solver ingestion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawSessionPoll {
    pub router_id: Option<String>,
    pub phase: String,
    pub generated_tokens: Option<i64>,
    pub prefill_done: Option<i64>,
    pub context_tokens: i64,
}

/// Raw single-backend poll snapshot emitted after dropping `BackendSlot::state`.
/// Preserves `prefill_tokens_total` presence as `Option<f64>` rather than coalescing missing to `0.0`.
#[derive(Debug, Clone, PartialEq)]
pub struct RawBackendPoll {
    pub backend_name: String,
    pub ts: f64,
    pub process_start_s: Option<f64>,
    pub prefill_tokens_total: Option<f64>,
    pub restarted: bool,
    pub model: Option<String>,
    pub engine_build: Option<String>,
    pub chip: Option<String>,
    pub gpu_cores: Option<u32>,
    pub mem_total_gb: Option<f64>,
    pub sessions: Vec<RawSessionPoll>,
}

/// Non-blocking callback invoked after releasing the backend slot mutex on every successful poll.
pub type SolverPollHook = Arc<dyn Fn(RawBackendPoll) + Send + Sync>;

/// Non-blocking callback invoked after releasing the backend slot mutex when a poll fails.
pub type SolverPollFailureHook = Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Debug, Default)]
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
    props: MetadataFetch,
    models: MetadataFetch,
    rates: Rates,
    health: SampleHealth,
    latest: LatestMetrics,
    series: SeriesRing,
    win_samples: VecDeque<Window5mSample>,
    prev_cumulative: Option<CumulativeSnapshot>,
    synth_start_s: Option<f64>,
    window_5m: Window5mSummary,
}

/// Outcome of the latest `/metrics.json` poll, with the data only a good poll can provide.
#[derive(Debug, Default)]
enum SampleHealth {
    #[default]
    Never,
    Ok {
        at: f64,
        /// Unrounded form of `latest.memory_gb`.
        raw_mem_gb: Option<f64>,
        raw_progress: RawProgressCounters,
        sessions: Vec<SessionSummary>,
    },
    Err {
        note: String,
        last_ok_at: Option<f64>,
    },
}

impl SampleHealth {
    fn is_ok(&self) -> bool {
        matches!(self, Self::Ok { .. })
    }

    fn fetched_at(&self) -> Option<f64> {
        match self {
            Self::Ok { at, .. } => Some(*at),
            Self::Err { last_ok_at, .. } => *last_ok_at,
            Self::Never => None,
        }
    }

    fn note(&self) -> &str {
        match self {
            Self::Err { note, .. } => note,
            Self::Never | Self::Ok { .. } => "",
        }
    }
}

/// Progress of an optional metadata document (`/props`, `/v1/models`).
///
/// Only a real 2xx answer reaches `Done`; a timeout or error stays `Needed` and is retried
/// after `retry_at`, so one bad poll never hides the document for good.
#[derive(Debug, Clone, Copy)]
enum MetadataFetch {
    Needed { retry_at: f64 },
    Done { at: f64 },
}

impl Default for MetadataFetch {
    fn default() -> Self {
        Self::Needed { retry_at: 0.0 }
    }
}

impl MetadataFetch {
    fn is_done(self) -> bool {
        matches!(self, Self::Done { .. })
    }

    /// Whether the document should be requested at `now` (`Done` ones when stale).
    fn due(self, now: f64) -> bool {
        match self {
            // A retry time far in the future means the clock stepped back.
            Self::Needed { retry_at } => now >= retry_at || retry_at - now > METADATA_RETRY_S,
            Self::Done { at } => (now - at).abs() >= MODELS_REFRESH_S,
        }
    }

    fn record(&mut self, answered: bool, now: f64) {
        *self = if answered {
            Self::Done { at: now }
        } else {
            Self::Needed {
                retry_at: now + METADATA_RETRY_S,
            }
        };
    }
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
            series: SeriesRing {
                cap: history.max(1),
                ..SeriesRing::default()
            },
            ..Self::default()
        }
    }

    fn update_window_5m(&mut self, m: &Value, now: f64) -> bool {
        let g = m.get("gauges").and_then(Value::as_object);
        let h = m.get("histograms").and_then(Value::as_object);
        let counters: BTreeMap<String, f64> = m
            .get("counters")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter_map(|(k, v)| Some((k.clone(), json_num(Some(v))?)))
            .collect();
        let (ttft_buckets, ttft_count, ttft_sum) = parse_ttft_histogram(h);
        let sample = Window5mSample {
            t: now,
            requests: counters.get("requests_total").copied().or(ttft_count),
            hits: counters.get("prefix_cache_hits_total").copied(),
            queries: counters.get("prefix_cache_queries_total").copied(),
            ttft_buckets: ttft_buckets.clone(),
            ttft_count,
        };
        let cumulative = CumulativeSnapshot {
            start: obj_num(g, "process_start_time_seconds"),
            counters,
            hist_totals: [
                hist_num(h, "decode_time_seconds", "sum"),
                hist_num(h, "decode_time_seconds", "count"),
                hist_num(h, "prefill_time_seconds", "sum"),
                hist_num(h, "prefill_time_seconds", "count"),
                ttft_count,
                ttft_sum,
            ],
            ttft_buckets,
        };

        let prev = self.prev_cumulative.as_ref();
        let restarted = prev.is_some_and(|prev| cumulative.restarted_since(prev));
        if restarted {
            self.win_samples.clear();
            self.props = MetadataFetch::default();
            self.models = MetadataFetch::default();
            self.model = None;
        }
        self.prev_cumulative = Some(cumulative);

        self.win_samples.push_back(sample);
        while self
            .win_samples
            .front()
            .is_some_and(|s| now - s.t > WINDOW_5M_S)
        {
            self.win_samples.pop_front();
        }

        self.window_5m = match (self.win_samples.front(), self.win_samples.back()) {
            (Some(base), Some(cur)) if self.win_samples.len() >= 2 => {
                let delta = |cur: Option<f64>, base: Option<f64>| Some(cur? - base?);
                Window5mSummary {
                    ttft_p50_ms: histogram_quantile(base, cur, 0.50),
                    ttft_p90_ms: histogram_quantile(base, cur, 0.90),
                    cache_hit_rate: delta(cur.hits, base.hits)
                        .zip(delta(cur.queries, base.queries))
                        .filter(|&(_, queries)| queries > 0.0)
                        .map(|(hits, queries)| rounded((hits / queries).clamp(0.0, 1.0), 4)),
                    requests: delta(cur.requests, base.requests).map_or(0, |d| d.max(0.0) as u64),
                }
            }
            _ => Window5mSummary::default(),
        };
        restarted
    }

    fn has_missing_hardware(&self) -> bool {
        self.mem_total_gb.is_none()
            || self.chip.is_none()
            || self.cpu_cores.is_none()
            || self.gpu_cores.is_none()
    }

    fn merge_hardware(&mut self, hw: &crate::hw::HardwareInfo) {
        let mem = hw.mem_total_gb.filter(|v| v.is_finite() && *v > 0.0);
        self.mem_total_gb = self.mem_total_gb.or(mem);
        self.chip = self.chip.take().or_else(|| hw.chip.clone());
        self.cpu_cores = self.cpu_cores.or(hw.cpu_cores.filter(|&n| n > 0));
        self.gpu_cores = self.gpu_cores.or(hw.gpu_cores.filter(|&n| n > 0));
    }

    fn sessions(&self) -> &[SessionSummary] {
        match &self.health {
            SampleHealth::Ok { sessions, .. } => sessions,
            _ => &[],
        }
    }

    fn raw_mem_gb(&self) -> Option<f64> {
        match self.health {
            SampleHealth::Ok { raw_mem_gb, .. } => raw_mem_gb,
            _ => None,
        }
    }

    fn raw_progress(&self) -> Option<RawProgressCounters> {
        match self.health {
            SampleHealth::Ok { raw_progress, .. } => Some(raw_progress),
            _ => None,
        }
    }

    fn apply_success(&mut self, m: &Value, now: f64, capture_raw: bool) -> Option<RawBackendPoll> {
        let was_ok = self.health.is_ok();
        let g = m.get("gauges").and_then(Value::as_object);
        let c = m.get("counters").and_then(Value::as_object);
        let rates = self.rates.update(Some(m), now);
        let restarted = self.update_window_5m(m, now);
        if !was_ok {
            self.props = MetadataFetch::default();
            self.models = MetadataFetch::default();
        }
        self.merge_hardware(&crate::hw::extract_hardware_from_json(m));

        let gauge = |key| g.and_then(|o| o.get(key));
        let running = json_int_or_zero(gauge("requests_running"));
        let waiting = json_int_or_zero(gauge("requests_waiting"));
        let prefilling = json_int_or_zero(gauge("requests_prefilling"));
        let tokens = |key| non_neg_f64(gauge(key)).map(|v| v.round() as i64);
        let count = |v: i64| v.max(0) as u64;

        let raw_mem_gb = obj_num(g, "memory_gb")
            .or_else(|| obj_num(g, "memory_mb").map(|mb| mb / 1024.0));

        let progress = [
            (c, "generation_tokens_total"),
            (c, "prefill_tokens_total"),
            (g, "generation_tokens_live"),
            (g, "prefill_tokens_live"),
        ];
        let raw_progress = RawProgressCounters {
            fetched_at: now,
            inflight: count(running).saturating_add(count(waiting)),
            prefilling: count(prefilling),
            progress_sum: progress.into_iter().fold(0_u64, |sum, (obj, key)| {
                sum.saturating_add(count(json_int_or_zero(obj.and_then(|o| o.get(key)))))
            }),
        };

        self.latest = LatestMetrics {
            decode_tps: rates.dec,
            prefill_tps: rates.pre,
            running,
            waiting,
            prefilling,
            memory_gb: raw_mem_gb.map(|gb| rounded(gb, 3)),
            gpu_pct: obj_num(g, "gpu_utilization_pct"),
            ttft_p50_ms: self.window_5m.ttft_p50_ms,
            ttft_p90_ms: self.window_5m.ttft_p90_ms,
            cache_hit_rate: self.window_5m.cache_hit_rate,
            prefill_tokens_live: tokens("prefill_tokens_live"),
            prefill_tokens_expected: tokens("prefill_tokens_expected"),
            prefill_last: rates.pre_last,
            prefill_last_age: rates.pre_last_age,
        };
        // Sub-second prefills complete between 1 Hz polls so gauges.requests_prefilling stays 0;
        // record the completed counter/histogram burst into series.prefill_tps on the tick it lands.
        let burst = rates
            .pre_last
            .filter(|v| *v > 0.0 && rates.pre_last_age == Some(0.0));
        let series_pre = rates.pre.filter(|v| *v > 0.0).or(burst).or(rates.pre);
        self.series.push(now, &self.latest, series_pre);

        let session_objs: Vec<&Map<String, Value>> = m
            .get("sessions")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_object)
            .collect();
        let sessions: Vec<SessionSummary> = session_objs
            .iter()
            .map(|sobj| SessionSummary::parse(sobj))
            .collect();
        let top_max_ctx = positive_i64(
            m.get("max_context")
                .or_else(|| m.get("max_context_tokens"))
                .or_else(|| m.get("context_length"))
                .or_else(|| gauge("max_context_tokens")),
        );
        self.max_context = top_max_ctx
            .or(self.max_context)
            .or_else(|| sessions.iter().find_map(|s| s.max_context));
        let live_model = clean_model_name(m.get("model").and_then(Value::as_str))
            .or_else(|| sessions.iter().find_map(|s| s.model.clone()));
        if live_model.is_some() {
            self.model = live_model;
        }
        let raw_poll = capture_raw.then(|| {
            let raw_sessions: Vec<RawSessionPoll> = session_objs
                .iter()
                .zip(sessions.iter())
                .map(|(sobj, s)| RawSessionPoll {
                    router_id: s
                        .router_id
                        .clone()
                        .or_else(|| clean_raw_fallback_id(first_of(sobj, &["id", "request_id"]))),
                    phase: s.phase.clone(),
                    generated_tokens: json_opt_strict_i64(sobj.get("generated_tokens")),
                    prefill_done: s.prefill_done,
                    context_tokens: s.context_tokens,
                })
                .collect();
            let engine_build = clean_model_name(
                m.get("build_id")
                    .or_else(|| m.get("engine_build"))
                    .and_then(Value::as_str),
            );
            let raw_start = obj_num(g, "process_start_time_seconds");
            if raw_start.is_some() {
                self.synth_start_s = None;
            } else if restarted || self.synth_start_s.is_none() {
                self.synth_start_s = Some(now);
            }
            RawBackendPoll {
                backend_name: self.name.clone(),
                ts: now,
                process_start_s: raw_start.or(self.synth_start_s),
                prefill_tokens_total: obj_num(c, "prefill_tokens_total"),
                restarted,
                model: self.model.clone(),
                engine_build,
                chip: self.chip.clone(),
                gpu_cores: self.gpu_cores,
                mem_total_gb: self.mem_total_gb,
                sessions: raw_sessions,
            }
        });
        self.health = SampleHealth::Ok {
            at: now,
            raw_mem_gb,
            raw_progress,
            sessions,
        };
        raw_poll
    }

    fn apply_failure(&mut self, note: String, now: f64) {
        self.synth_start_s = None;
        let rates = self.rates.update(None, now);
        self.health = SampleHealth::Err {
            note,
            last_ok_at: self.health.fetched_at(),
        };
        self.latest = LatestMetrics {
            prefill_last: rates.pre_last,
            prefill_last_age: rates.pre_last_age,
            ttft_p50_ms: self.window_5m.ttft_p50_ms,
            ttft_p90_ms: self.window_5m.ttft_p90_ms,
            cache_hit_rate: self.window_5m.cache_hit_rate,
            ..LatestMetrics::default()
        };
        self.series.push(now, &self.latest, None);
    }

    fn to_snapshot_json(&self) -> Value {
        let head = [
            ("at", json!(self.at)),
            ("box", json!(self.box_name)),
            ("ok", json!(self.health.is_ok())),
            ("note", json!(self.health.note())),
            ("fetched_at", json!(self.health.fetched_at())),
        ];
        let known = [
            ("mem_total_gb", json!(self.mem_total_gb)),
            ("chip", json!(self.chip)),
            ("cpu_cores", json!(self.cpu_cores)),
            ("gpu_cores", json!(self.gpu_cores)),
            ("model", json!(self.model)),
            ("max_context", json!(self.max_context)),
        ];
        let tail = [
            ("latest", json!(self.latest)),
            ("series", json!(self.series)),
            ("window_5m", json!(self.window_5m)),
            ("sessions", json!(self.sessions())),
        ];
        let fields = head
            .into_iter()
            .chain(known.into_iter().filter(|(_, v)| !v.is_null()))
            .chain(tail);
        Value::Object(fields.map(|(k, v)| (k.to_string(), v)).collect())
    }

    fn to_node_metrics(&self, now: f64) -> NodeMetrics {
        let last = self.rates.sample(now, None, None, None);
        NodeMetrics {
            fetched_at: self.health.fetched_at(),
            ok: self.health.is_ok(),
            gpu_pct: self.latest.gpu_pct,
            mem_gb: self.raw_mem_gb(),
            mem_total_gb: self.mem_total_gb,
            decode_tps: self.latest.decode_tps,
            prefill_tps: self.latest.prefill_tps,
            decode_last: last.dec_last,
            prefill_last: last.pre_last,
            decode_last_age: last.dec_last_age,
            prefill_last_age: last.pre_last_age,
            busy: self.latest.running > 0 || self.latest.prefilling > 0,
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

fn failed(note: impl Into<String>) -> Fetched {
    (false, None, note.into())
}

fn get_request<'a>(
    path: &'a str,
    host_hdr: &'a str,
    headers: &'a [(&'a str, &'a str)],
    max_body_bytes: usize,
) -> HttpRawReq<'a> {
    HttpRawReq {
        method: Method::GET,
        path,
        host_hdr,
        headers,
        body: Bytes::new(),
        max_body_bytes,
        // `sample_slot` owns the deadline.
        timeout: Duration::from_secs_f64(crate::util::MAX_SAFE_DURATION_SECS),
        connect_timeout: None,
        nodelay: false,
        tls: None,
    }
}

fn bearer(api_key: Option<&str>) -> Option<String> {
    api_key.filter(|k| !k.is_empty()).map(|k| format!("Bearer {k}"))
}

fn decode_json(path: &str, response: Result<HttpRawResp, HttpRawErr>) -> Fetched {
    let response = match response {
        Ok(r) => r,
        Err(HttpRawErr::Build(_)) => return failed("fetch error"),
        Err(HttpRawErr::Body(_)) => return failed("invalid response"),
        Err(_) => return failed("server unreachable"),
    };
    match response.status {
        200 => {}
        502 => return failed("server unreachable"),
        status => return failed(format!("{path} answered {status}")),
    }
    match serde_json::from_slice::<Value>(&response.body) {
        Ok(val) if val.is_object() => (true, Some(val), String::new()),
        _ => failed("invalid json"),
    }
}

#[cfg(test)]
async fn http_fetch_metrics_io<IO>(stream: IO, host_header: &str, api_key: Option<&str>) -> Fetched
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let auth = bearer(api_key);
    let headers: Vec<_> = auth.iter().map(|v| ("authorization", v.as_str())).collect();
    let request = get_request("/metrics.json", host_header, &headers, MAX_METRICS_BODY_BYTES);
    decode_json(
        request.path,
        crate::util::http_raw_on_io_with(stream, &request, |s| s == 200).await,
    )
}

async fn http_get_json(
    backend: &BackendSpec,
    path: &str,
    api_key: Option<&str>,
    max_body_bytes: usize,
) -> Fetched {
    if backend.scheme != "http" {
        return failed("https not supported");
    }
    let addr = backend.addr();
    let auth = bearer(api_key);
    let headers: Vec<_> = auth.iter().map(|v| ("authorization", v.as_str())).collect();
    let request = get_request(path, &addr, &headers, max_body_bytes);
    decode_json(
        path,
        crate::util::http_raw_request_with(&addr, &request, |s| s == 200).await,
    )
}

async fn http_fetch_metrics(backend: &BackendSpec, api_key: Option<&str>) -> Fetched {
    http_get_json(backend, "/metrics.json", api_key, MAX_METRICS_BODY_BYTES).await
}

/// Fetcher for the optional `/props` and `/v1/models` documents.
fn document_fetcher(path: &'static str) -> PropsFetcherFn {
    Arc::new(move |spec, key| {
        Box::pin(async move { http_get_json(spec, path, key, MAX_PROPS_BODY_BYTES).await.1 })
    })
}

/// The first item flagged healthy, else the first item.
fn healthy_or_first<T>(items: impl Iterator<Item = (bool, T)>) -> Option<T> {
    let mut fallback = None;
    for (healthy, item) in items {
        if healthy {
            return Some(item);
        }
        fallback.get_or_insert(item);
    }
    fallback
}

/// Predicate deciding whether a backend's network probe should be skipped (e.g. idle sleep).
pub type SkipProbeHook = Arc<dyn Fn(&str) -> bool + Send + Sync>;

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
    solver_poll_hook: OnceLock<SolverPollHook>,
    solver_poll_failure_hook: OnceLock<SolverPollFailureHook>,
    skip_probe_hook: OnceLock<SkipProbeHook>,
}

impl BackendSampler {
    pub fn new(
        backends: Vec<BackendSpec>,
        api_key: Option<String>,
        interval_s: f64,
        history: usize,
    ) -> Arc<Self> {
        Self::new_with_all_hooks(
            backends,
            api_key,
            interval_s,
            history,
            Arc::new(|spec, key| Box::pin(http_fetch_metrics(spec, key))),
            Some(document_fetcher("/props")),
            Some(document_fetcher("/v1/models")),
            Arc::new(unix_now_s),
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
            solver_poll_hook: OnceLock::new(),
            solver_poll_failure_hook: OnceLock::new(),
            skip_probe_hook: OnceLock::new(),
        })
    }

    /// Install an optional predicate to skip network probes for sleeping backends.
    pub fn set_skip_probe_hook(&self, hook: SkipProbeHook) {
        let _ = self.skip_probe_hook.set(hook);
    }

    /// Install an optional non-blocking hook called after dropping the slot mutex on every good poll.
    pub fn set_solver_poll_hook(&self, hook: SolverPollHook) {
        let _ = self.solver_poll_hook.set(hook);
    }

    /// Install an optional non-blocking hook called after dropping the slot mutex when a poll fails.
    pub fn set_solver_poll_failure_hook(&self, hook: SolverPollFailureHook) {
        let _ = self.solver_poll_failure_hook.set(hook);
    }

    fn emit_solver_poll(&self, poll: RawBackendPoll) {
        if let Some(hook) = self.solver_poll_hook.get() {
            hook(poll);
        }
    }

    fn emit_solver_poll_failure(&self, backend_name: &str) {
        if let Some(hook) = self.solver_poll_failure_hook.get() {
            hook(backend_name);
        }
    }

    fn interval(&self) -> Duration {
        crate::util::safe_duration_secs(self.interval_s, 0.05, crate::util::MAX_SAFE_DURATION_SECS)
    }

    /// Spawns the periodic background polling loop until `shutdown` becomes `true`.
    pub fn start(
        self: &Arc<Self>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let sampler = Arc::clone(self);
        tokio::spawn(async move {
            let interval = sampler.interval();
            let poll = async {
                loop {
                    let started = tokio::time::Instant::now();
                    sampler.sample_once().await;
                    tokio::time::sleep(interval.saturating_sub(started.elapsed())).await;
                }
            };
            let stop = async {
                let _ = shutdown.wait_for(|stop| *stop).await;
            };
            tokio::select! {
                biased;
                _ = stop => {}
                _ = poll => {}
            }
        })
    }

    /// Polls all configured backends concurrently with per-fetch timeout `interval_s`.
    /// Never holds any lock across `.await`.
    pub async fn sample_once(&self) {
        if self.slots.is_empty() {
            return;
        }
        let now = (self.clock)();
        let timeout = self.interval();
        join_all(self.slots.iter().map(|slot| self.sample_slot(slot, now, timeout))).await;
    }

    async fn sample_slot(&self, slot: &BackendSlot, now: f64, timeout: Duration) {
        if self.skip_probe_hook.get().is_some_and(|skip| skip(&slot.spec.name)) {
            lock(&slot.state).apply_failure("idle_sleep: sleeping".to_string(), now);
            return;
        }
        if slot
            .in_flight
            .compare_exchange(false, true, AtomicOrdering::AcqRel, AtomicOrdering::Acquire)
            .is_err()
        {
            lock(&slot.state).apply_failure("timeout".to_string(), now);
            self.emit_solver_poll_failure(&slot.spec.name);
            return;
        }
        let _guard = InFlightGuard(&slot.in_flight);
        let key = self.api_key.as_deref();
        let res = tokio::time::timeout(timeout, (self.fetcher)(&slot.spec, key)).await;

        let capture_raw = self.solver_poll_hook.get().is_some();
        let (mut need_props, need_models, raw_poll) = {
            let mut st = lock(&slot.state);
            match res {
                Ok((true, Some(payload), _)) => {
                    let raw = st.apply_success(&payload, now, capture_raw);
                    (
                        !st.props.is_done() && st.props.due(now) && st.has_missing_hardware(),
                        st.models.due(now) && (st.model.is_none() || st.sessions().is_empty()),
                        raw,
                    )
                }
                other => {
                    let note = other.map_or_else(|_| "timeout".to_string(), |(_, _, note)| note);
                    st.apply_failure(note, now);
                    drop(st);
                    self.emit_solver_poll_failure(&slot.spec.name);
                    return;
                }
            }
        };
        if let Some(poll) = raw_poll {
            self.emit_solver_poll(poll);
        }
        let limit = timeout.min(Duration::from_secs(2));

        if let Some(fetch) = self.models_fetcher.as_ref().filter(|_| need_models) {
            let models = tokio::time::timeout(limit, fetch(&slot.spec, key))
                .await
                .ok()
                .flatten();
            let mut st = lock(&slot.state);
            if let Some(model) = models.as_ref().and_then(extract_model_from_models_json) {
                st.model = Some(model);
            } else if st.model.is_none() && !st.props.is_done() && st.props.due(now) {
                need_props = true;
            }
            st.models.record(models.is_some(), now);
        }

        if let Some(fetch) = self.props_fetcher.as_ref().filter(|_| need_props) {
            let props = tokio::time::timeout(limit, fetch(&slot.spec, key))
                .await
                .ok()
                .flatten();
            let mut st = lock(&slot.state);
            if let Some(val) = &props {
                st.merge_hardware(&crate::hw::extract_hardware_from_json(val));
                if st.model.is_none() {
                    st.model = extract_model_from_props_json(val);
                }
            }
            st.props.record(props.is_some(), now);
        }
    }

    fn state(&self, backend_name: &str) -> Option<MutexGuard<'_, BackendState>> {
        let &idx = self.by_name.get(backend_name)?;
        Some(lock(&self.slots[idx].state))
    }

    /// Directly ingests a sample for deterministic unit tests.
    pub fn ingest_sample(
        &self,
        backend_name: &str,
        metrics: Option<Value>,
        note: String,
        now: f64,
    ) {
        let capture_raw = self.solver_poll_hook.get().is_some();
        let (raw_poll, failed) = {
            let Some(mut st) = self.state(backend_name) else {
                return;
            };
            match metrics {
                Some(ref payload) => (st.apply_success(payload, now, capture_raw), false),
                None => {
                    st.apply_failure(note, now);
                    (None, true)
                }
            }
        };
        if let Some(poll) = raw_poll {
            self.emit_solver_poll(poll);
        } else if failed {
            self.emit_solver_poll_failure(backend_name);
        }
    }
}

impl SamplerApi for BackendSampler {
    fn snapshot(&self) -> Value {
        let now = (self.clock)();
        let backends: Map<String, Value> = self
            .slots
            .iter()
            .map(|slot| {
                let st = lock(&slot.state);
                (st.name.clone(), st.to_snapshot_json())
            })
            .collect();
        json!({
            "now": now,
            "interval_s": self.interval_s,
            "backends": Value::Object(backends),
        })
    }

    fn node_metrics(&self, box_name: &str) -> Option<NodeMetrics> {
        let matches = self.by_box.get(box_name)?;
        let now = (self.clock)();
        healthy_or_first(matches.iter().map(|&idx| {
            let metrics = lock(&self.slots[idx].state).to_node_metrics(now);
            (metrics.ok, metrics)
        }))
    }

    fn raw_progress(&self, backend_name: &str) -> Option<RawProgressCounters> {
        let st = self.state(backend_name)?;
        st.raw_progress()
    }

    fn primary_loaded_model(&self) -> Option<String> {
        healthy_or_first(self.slots.iter().filter_map(|slot| {
            let st = lock(&slot.state);
            let model = st.model.clone().filter(|m| !m.trim().is_empty())?;
            Some((st.health.is_ok(), model))
        }))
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
        assert!(out0.serving());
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
        assert!(!outputs[7].serving());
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

    #[tokio::test]
    async fn cached_prefix_restore_does_not_inflate_live_prefill_tps() {
        let now_bits = Arc::new(AtomicU64::new(100.0_f64.to_bits()));
        let now_clone = Arc::clone(&now_bits);
        let clock: ClockFn = Arc::new(move || f64::from_bits(now_clone.load(AtomicOrdering::SeqCst)));

        let tick = Arc::new(AtomicU64::new(0));
        let tick_c = Arc::clone(&tick);
        let fetcher: FetcherFn = Arc::new(move |_spec, _api_key| {
            let n = tick_c.fetch_add(1, AtomicOrdering::SeqCst);
            Box::pin(async move {
                let (processed, cache) = match n {
                    0 => (0, 0),
                    1 => (175_000, 175_000),
                    _ => (178_000, 175_000),
                };
                let payload = json!({
                    "gauges": {
                        "process_start_time_seconds": 10.0,
                        "generation_tokens_live": 0,
                        "prefill_tokens_live": processed,
                        "prefill_tokens_expected": 180_000,
                        "requests_running": 1,
                        "requests_prefilling": 1,
                    },
                    "counters": {
                        "generation_tokens_total": 0,
                        "prefill_tokens_total": 0,
                    },
                    "histograms": {
                        "decode_time_seconds": { "sum": 0.0 },
                        "prefill_time_seconds": { "sum": 0.0 },
                    },
                    "sessions": [{
                        "id": 1,
                        "phase": "prefill",
                        "context_tokens": 180_000,
                        "cached_tokens": cache,
                        "prefill": { "total": 180_000, "cache": cache, "processed": processed, "time_ms": n * 1000 }
                    }]
                });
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
        assert_eq!(
            snap1["backends"]["S1"]["latest"]["prefill_tps"],
            json!(0.0),
            "pure cache restore must report 0 prefill tok/s, not 175K tok/s"
        );

        now_bits.store(102.0_f64.to_bits(), AtomicOrdering::SeqCst);
        sampler.sample_once().await;
        let snap2 = sampler.snapshot();
        assert_eq!(
            snap2["backends"]["S1"]["latest"]["prefill_tps"],
            json!(1500.0),
            "only the 3,000 uncached tokens over 2s must count toward prefill_tps"
        );
    }

    #[tokio::test]
    async fn non_200_response_reports_status_without_reading_body() {
        let (client, mut server) = tokio::io::duplex(4096);
        let srv = tokio::spawn(async move {
            let mut buf = [0u8; 512];
            let _ = tokio::io::AsyncReadExt::read(&mut server, &mut buf).await;
            let hdr = b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 20000000\r\nConnection: close\r\n\r\n";
            let _ = tokio::io::AsyncWriteExt::write_all(&mut server, hdr).await;
        });
        let (ok, data, err) = http_fetch_metrics_io(client, "127.0.0.1:1", None).await;
        assert!(!ok);
        assert!(data.is_none());
        assert_eq!(err, "/metrics.json answered 500");
        let _ = srv.await;
    }
    #[tokio::test]
    async fn props_timeout_or_error_does_not_suppress_retry() {
        let now = Arc::new(Mutex::new(1000.0_f64));
        let now_cl = Arc::clone(&now);
        let clock: ClockFn = Arc::new(move || *now_cl.lock().unwrap());
        let fetcher: FetcherFn = Arc::new(|_b, _key| {
            Box::pin(async move {
                (true, Some(json!({"gauges": {"requests_running": 0}, "counters": {}})), String::new())
            })
        });
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_cl = Arc::clone(&calls);
        let props_fetcher: PropsFetcherFn = Arc::new(move |_b, _key| {
            let n = calls_cl.fetch_add(1, AtomicOrdering::SeqCst);
            Box::pin(async move {
                match n {
                    // First answer never arrives (times out), second is a 404-style miss.
                    0 => {
                        tokio::time::sleep(Duration::from_secs(30)).await;
                        None
                    }
                    1 => None,
                    _ => Some(json!({"hardware": {"chip": "Apple M5 Max", "cpu_cores": 18, "gpu_cores": 40},
                                     "memory": {"total_bytes": 137_438_953_472_u64}})),
                }
            })
        });
        let sampler = BackendSampler::new_with_all_hooks(
            vec![spec("N1", "10.0.0.10", 11311, "mac1", None)],
            None,
            0.1,
            10,
            fetcher,
            Some(props_fetcher),
            None,
            clock,
            false,
        );

        sampler.sample_once().await;
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
        assert!(sampler.snapshot()["backends"]["N1"].get("chip").is_none());

        // Inside the retry window nothing is re-requested.
        *now.lock().unwrap() = 1001.0;
        sampler.sample_once().await;
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);

        // After it, a miss is retried again; a good answer is applied and then final.
        *now.lock().unwrap() = 1000.0 + METADATA_RETRY_S;
        sampler.sample_once().await;
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 2);
        *now.lock().unwrap() = 1000.0 + 2.0 * METADATA_RETRY_S;
        sampler.sample_once().await;
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 3);
        assert_eq!(sampler.snapshot()["backends"]["N1"]["chip"], json!("M5 Max"));
        *now.lock().unwrap() = 1000.0 + 3.0 * METADATA_RETRY_S;
        sampler.sample_once().await;
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 3);
    }

    #[test]
    fn failed_sample_after_success_keeps_last_ok_time_and_drops_sessions() {
        let sampler = BackendSampler::new_with_hooks(
            vec![spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0))],
            None,
            1.0,
            10,
            Arc::new(|_b, _k| Box::pin(async { (false, None, String::new()) })),
            Arc::new(|| 0.0),
        );
        let snap = sampler.snapshot();
        assert_eq!(snap["backends"]["S1"]["ok"], json!(false));
        assert!(snap["backends"]["S1"]["fetched_at"].is_null());

        let payload = json!({
            "gauges": {"requests_running": 1, "memory_gb": 4.0},
            "sessions": [{"id": "a", "phase": "decode"}],
        });
        sampler.ingest_sample("S1", Some(payload), String::new(), 10.0);
        assert_eq!(sampler.snapshot()["backends"]["S1"]["sessions"].as_array().unwrap().len(), 1);

        sampler.ingest_sample("S1", None, "boom".to_string(), 11.0);
        let snap = sampler.snapshot();
        assert_eq!(snap["backends"]["S1"]["note"], json!("boom"));
        assert_eq!(snap["backends"]["S1"]["fetched_at"], json!(10.0));
        assert_eq!(snap["backends"]["S1"]["sessions"], json!([]));
        assert!(sampler.raw_progress("S1").is_none());
    }

    #[test]
    fn huge_counter_probe_rejects_u64_above_i64_max() {
        assert_eq!(json_opt_strict_i64(Some(&json!(i64::MAX))), Some(i64::MAX));
        assert_eq!(json_opt_strict_i64(Some(&json!(9_223_372_036_854_775_808u64))), None);
        assert_eq!(json_opt_strict_i64(Some(&json!(u64::MAX))), None);
        assert_eq!(json_opt_strict_i64(Some(&json!(9_223_372_036_854_775_808.0))), None);
        assert_eq!(json_opt_strict_i64(Some(&json!(i64::MIN))), Some(i64::MIN));

        let seen = Arc::new(Mutex::new(Vec::<Option<i64>>::new()));
        let seen_hook = Arc::clone(&seen);
        let sampler = BackendSampler::new_with_hooks(
            vec![spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0))],
            None,
            1.0,
            10,
            Arc::new(|_b, _k| Box::pin(async { (false, None, String::new()) })),
            Arc::new(|| 1000.0),
        );
        sampler.set_solver_poll_hook(Arc::new(move |raw| {
            seen_hook
                .lock()
                .unwrap()
                .push(raw.sessions.first().and_then(|s| s.generated_tokens));
        }));
        sampler.ingest_sample(
            "S1",
            Some(json!({
                "model": "Qwen3",
                "build_id": "b1",
                "gauges": {"requests_running": 1, "process_start_time_seconds": 100.0},
                "counters": {"prefill_tokens_total": 0.0},
                "sessions": [
                    {"router_id": "r1", "phase": "decode", "generated_tokens": 9_223_372_036_854_775_808u64, "context_tokens": 2048}
                ]
            })),
            String::new(),
            1000.0,
        );
        assert_eq!(*seen.lock().unwrap(), vec![None]);
    }

    #[test]
    fn raw_poll_falls_back_to_request_id_and_tracks_synth_start_across_restart_and_failure() {
        let seen = Arc::new(Mutex::new(Vec::<RawBackendPoll>::new()));
        let seen_hook = Arc::clone(&seen);
        let sampler = BackendSampler::new_with_hooks(
            vec![spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0))],
            None,
            1.0,
            10,
            Arc::new(|_b, _k| Box::pin(async { (false, None, String::new()) })),
            Arc::new(|| 1000.0),
        );
        sampler.set_solver_poll_hook(Arc::new(move |raw| {
            seen_hook.lock().unwrap().push(raw);
        }));
        let poll = |pre: f64, req_id: u64, gen_tok: u64| {
            json!({
                "gauges": {"requests_running": 1, "requests_decoding": 1},
                "counters": {"prefill_tokens_total": pre, "generation_tokens_total": gen_tok},
                "sessions": [{
                    "model": "DeepSeek-V4.1",
                    "request_id": req_id,
                    "phase": "decode",
                    "context_tokens": 249986,
                    "cached_tokens": 248757,
                    "generated_tokens": gen_tok
                }]
            })
        };

        sampler.ingest_sample("S1", Some(poll(100.0, 39, 10)), String::new(), 1000.0);
        sampler.ingest_sample("S1", Some(poll(100.0, 39, 60)), String::new(), 1001.0);
        // Counter rollback simulates backend restart while process_start_time_seconds is absent.
        sampler.ingest_sample("S1", Some(poll(0.0, 1, 5)), String::new(), 1002.0);
        // Transient failure clears synth_start_s so post-outage polls never stitch.
        sampler.ingest_sample("S1", None, "down".to_string(), 1003.0);
        sampler.ingest_sample("S1", Some(poll(0.0, 2, 12)), String::new(), 1004.0);

        let polls = seen.lock().unwrap();
        assert_eq!(polls.len(), 4);
        assert_eq!(polls[0].sessions[0].router_id.as_deref(), Some("req:39"));
        assert_eq!(polls[0].process_start_s, Some(1000.0));
        assert_eq!(polls[1].process_start_s, Some(1000.0));
        assert!(!polls[1].restarted);
        assert_eq!(polls[2].sessions[0].router_id.as_deref(), Some("req:1"));
        assert_eq!(polls[2].process_start_s, Some(1002.0));
        assert!(polls[2].restarted);
        assert_eq!(polls[3].process_start_s, Some(1004.0));
        // Dashboard SessionSummary.router_id stays None (only RawSessionPoll uses req:<id>).
        assert!(sampler.snapshot()["backends"]["S1"]["sessions"][0].get("router_id").is_none());
    }

    #[test]
    fn raw_poll_fallback_request_id_never_truncates_colliding_long_ids() {
        let seen = Arc::new(Mutex::new(Vec::<RawBackendPoll>::new()));
        let seen_hook = Arc::clone(&seen);
        let sampler = BackendSampler::new_with_hooks(
            vec![spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0))],
            None,
            1.0,
            10,
            Arc::new(|_b, _k| Box::pin(async { (false, None, String::new()) })),
            Arc::new(|| 1000.0),
        );
        sampler.set_solver_poll_hook(Arc::new(move |raw| {
            seen_hook.lock().unwrap().push(raw);
        }));
        let id_a = format!("{}A", "x".repeat(64));
        let id_b = format!("{}B", "x".repeat(64));
        let id_too_long = "y".repeat(257);
        let payload = |id: &str| {
            json!({
                "gauges": {"requests_running": 1, "process_start_time_seconds": 10.0},
                "counters": {"prefill_tokens_total": 1.0},
                "sessions": [{"request_id": id, "phase": "decode", "generated_tokens": 10, "context_tokens": 100}]
            })
        };
        sampler.ingest_sample("S1", Some(payload(&id_a)), String::new(), 1000.0);
        sampler.ingest_sample("S1", Some(payload(&id_b)), String::new(), 1001.0);
        sampler.ingest_sample("S1", Some(payload(&id_too_long)), String::new(), 1002.0);
        let polls = seen.lock().unwrap();
        assert_eq!(polls[0].sessions[0].router_id.as_deref(), Some(format!("req:{id_a}").as_str()));
        assert_eq!(polls[1].sessions[0].router_id.as_deref(), Some(format!("req:{id_b}").as_str()));
        assert_ne!(polls[0].sessions[0].router_id, polls[1].sessions[0].router_id);
        assert_eq!(polls[2].sessions[0].router_id, None);
    }

    #[test]
    fn uncached_prefill_live_handles_zero_cache_shadow_partial_mixed_and_case() {
        // prefill.cache: 0 must not shadow non-zero top-level cached_tokens.
        let m_zero_shadow = json!({
            "gauges": { "requests_prefilling": 1 },
            "sessions": [{
                "phase": "prefill",
                "cached_tokens": 175_000,
                "prefill": { "cache": 0, "processed": 175_000 }
            }]
        });
        assert_eq!(uncached_prefill_live(&m_zero_shadow, 175_000.0), 0.0);

        // Case-insensitive phase matching.
        let m_upper = json!({
            "gauges": { "requests_prefilling": 1 },
            "sessions": [{
                "phase": "PREFILL",
                "cached_tokens": 175_000,
                "prefill": { "cache": 175_000, "processed": 178_000 }
            }]
        });
        assert_eq!(uncached_prefill_live(&m_upper, 178_000.0), 3_000.0);

        // Partial sessions (requests_prefilling=2, only 1 session listed) must fall back to gauge.
        let m_partial = json!({
            "gauges": { "requests_prefilling": 2 },
            "sessions": [{
                "phase": "prefill",
                "prefill": { "cache": 0, "processed": 0 }
            }]
        });
        assert_eq!(uncached_prefill_live(&m_partial, 100_000.0), 100_000.0);

        // Fallback branch (no prefill.processed, top-level cached_tokens only) subtracts cache from gauge.
        let m_fallback = json!({
            "gauges": { "requests_prefilling": 1 },
            "sessions": [{
                "phase": "prefill",
                "cached_tokens": 175_000
            }]
        });
        assert_eq!(uncached_prefill_live(&m_fallback, 178_500.0), 3_500.0);

        // Mixed session shapes with gauge already excluding cache never drop below session uncached work.
        let m_mixed = json!({
            "gauges": { "requests_prefilling": 2 },
            "sessions": [
                { "phase": "prefill", "prefill": { "cache": 0, "processed": 2_000 } },
                { "phase": "prefill", "cached_tokens": 50_000 }
            ]
        });
        assert_eq!(uncached_prefill_live(&m_mixed, 4_000.0), 2_000.0);
    }

    #[tokio::test]
    async fn skip_probe_hook_skips_network_fetch_for_sleeping_backend() {
        let b1 = spec("S1", "127.0.0.1", 11311, "studio1", Some(256.0));
        let b2 = spec("S2", "10.254.12.2", 11312, "studio2", Some(256.0));
        let fetched = Arc::new(Mutex::new(Vec::<String>::new()));
        let fetched_c = Arc::clone(&fetched);
        let fetcher: FetcherFn = Arc::new(move |spec, _key| {
            let f = Arc::clone(&fetched_c);
            let name = spec.name.clone();
            Box::pin(async move {
                f.lock().unwrap().push(name);
                (true, Some(json!({"gauges": {"requests_running": 0}})), String::new())
            })
        });
        let sampler = BackendSampler::new_with_hooks(
            vec![b1, b2],
            None,
            1.0,
            5,
            fetcher,
            Arc::new(|| 100.0),
        );
        sampler.set_skip_probe_hook(Arc::new(|name: &str| name == "S2"));
        sampler.sample_once().await;
        assert_eq!(*fetched.lock().unwrap(), vec!["S1".to_string()]);
        let snap = sampler.snapshot();
        assert_eq!(snap["backends"]["S2"]["ok"], json!(false));
        assert_eq!(snap["backends"]["S2"]["note"], json!("idle_sleep: sleeping"));
    }
}
