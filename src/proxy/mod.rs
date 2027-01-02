//! HTTP/1.1 proxy, route table, static dashboard serving, auth, and streaming relay.

pub mod cache_anomaly;
pub mod relay;

use std::collections::{BTreeMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http::{header, HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch, Notify};
use tokio::task::JoinHandle;

use crate::feed::tail::{extract_usage, prompt_tail, PROMPT_TAIL_CHARS};
use crate::feed::{RequestFeed, FEED_DEFAULT_LIMIT, FEED_MAX};
use crate::router::{
    chat_cache_variant, fetch_metrics, is_memory_refusal, message_chain, parse_request,
    rewrite_top_level_model, GenerationGuard, InflightBranchGuard, InflightGuard, PrefillHint,
    Router, CONNECT_S, GENERATION_PATHS, LONG_PREFILL_TOKENS,
};
use crate::sidecar::{SidecarInflightGuard, SidecarPool};
use crate::stats::{HistoryQuery, StatsStore, StatsWindow};
use crate::types::{
    unix_now_s, BackendSpec, ClusterApi, DisplayApi, NoopCluster, RequestPriority, SamplerApi,
};
use crate::util::{error_chain, round_dp};
use relay::{
    attach_request_meta, build_buffered_response, connection_hop_headers, content_length,
    empty_body, extract_normalized_usage_counts, extract_request_meta, extract_usage_counts,
    full_body, is_hop_header, peek_client_gone, read_buffered_400,
    start_streaming_relay_cancellable, Buffered400, ProxyBody, RelayEnd, RelayOutcome,
    RelayPhase, RelayProgress, RequestMeta, UsageTail, PIN_GROUP_HEADER, SESSION_KEY_HEADER,
};
use cache_anomaly::CacheAnomalyTracker;
use crate::feed::tail::REQUEST_ID_HEADER;

use crate::feed::auth::{check_api_key, metrics_for_caller};
use crate::keys::{authenticate_request, AuthPrincipal, ClientKeyStore, KeyRights};
use crate::util::is_loopback_ip;

const MAX_CONTROL_JSON_BYTES: usize = 1048576;
const CONTROL_BODY_TIMEOUT: Duration = Duration::from_secs(15);
pub const MAX_REQUEST_BODY_BYTES: usize = 256 * 1024 * 1024;
const ADMISSION_MAX_WAIT: Duration = Duration::from_secs(120);
const DEFAULT_LOW_PRIORITY_YIELD: Duration = Duration::from_secs(30);

/// Lock-free request priority gate ensuring `RequestPriority::Low` primary-generation requests
/// yield while normal/interactive requests are queued or the serving slots are saturated, without
/// holding any mutex across `.await`.
pub struct PriorityGate {
    active_normal: AtomicUsize,
    queued_normal: AtomicUsize,
    low_waiters: AtomicUsize,
    normal_drained: Notify,
    yield_timeout: Duration,
}

pub(crate) struct NormalPriorityGuard {
    gate: Arc<PriorityGate>,
}

impl Drop for NormalPriorityGuard {
    fn drop(&mut self) {
        if self.gate.active_normal.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.gate.normal_drained.notify_waiters();
        }
    }
}

/// A normal request waiting for admission; low-priority traffic yields while any exists.
struct QueuedNormalGuard<'a> {
    gate: &'a PriorityGate,
}

impl Drop for QueuedNormalGuard<'_> {
    fn drop(&mut self) {
        if self.gate.queued_normal.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.gate.normal_drained.notify_waiters();
        }
    }
}

struct LowWaiterGuard<'a> {
    gate: &'a PriorityGate,
}

impl Drop for LowWaiterGuard<'_> {
    fn drop(&mut self) {
        self.gate.low_waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

impl PriorityGate {
    pub fn new(yield_timeout: Duration) -> Self {
        Self {
            active_normal: AtomicUsize::new(0),
            queued_normal: AtomicUsize::new(0),
            low_waiters: AtomicUsize::new(0),
            normal_drained: Notify::new(),
            yield_timeout,
        }
    }

    pub(crate) fn enter_normal(self: &Arc<Self>) -> NormalPriorityGuard {
        self.active_normal.fetch_add(1, Ordering::AcqRel);
        NormalPriorityGuard {
            gate: Arc::clone(self),
        }
    }

    fn queue_normal(&self) -> QueuedNormalGuard<'_> {
        self.queued_normal.fetch_add(1, Ordering::AcqRel);
        QueuedNormalGuard { gate: self }
    }

    pub(crate) fn queued_normal(&self) -> usize {
        self.queued_normal.load(Ordering::Acquire)
    }

    pub(crate) async fn yield_if_contended(
        self: &Arc<Self>,
        budget: Duration,
        slot_freed: &tokio::sync::Notify,
        should_yield: impl Fn() -> bool,
    ) -> u64 {
        if self.active_normal.load(Ordering::Acquire) == 0 || !should_yield() || budget.is_zero() {
            return 0;
        }
        let start = tokio::time::Instant::now();
        let deadline = start + budget;
        self.low_waiters.fetch_add(1, Ordering::AcqRel);
        let _waiter = LowWaiterGuard { gate: self };

        loop {
            let normal_notified = self.normal_drained.notified();
            let slot_notified = slot_freed.notified();
            tokio::pin!(normal_notified);
            tokio::pin!(slot_notified);
            normal_notified.as_mut().enable();
            slot_notified.as_mut().enable();
            if self.active_normal.load(Ordering::Acquire) == 0
                || !should_yield()
                || tokio::time::Instant::now() >= deadline
            {
                return start.elapsed().as_millis() as u64;
            }
            tokio::select! {
                _ = &mut normal_notified => {}
                _ = &mut slot_notified => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return start.elapsed().as_millis() as u64;
                }
            }
        }
    }

    pub fn stats(&self) -> Value {
        json!({
            "normal_inflight": self.active_normal.load(Ordering::Relaxed),
            "normal_queued": self.queued_normal.load(Ordering::Relaxed),
            "low_waiters": self.low_waiters.load(Ordering::Relaxed),
            "low_yield_s": round_dp(self.yield_timeout.as_secs_f64(), 1),
        })
    }
}

const DASHBOARD_INDEX_HTML: &[u8] = include_bytes!("../../mlx_router/dashboard/index.html");
const DASHBOARD_APP_JS: &[u8] = include_bytes!("../../mlx_router/dashboard/app.js");
const DASHBOARD_RGL_CORE_JS: &[u8] = include_bytes!("../../mlx_router/dashboard/rgl-core.js");
const DASHBOARD_STYLE_CSS: &[u8] = include_bytes!("../../mlx_router/dashboard/style.css");

static REQ_ID_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_request_id() -> String {
    let seq = REQ_ID_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = (unix_now_s() * 1_000_000_000.0) as u64;
    let digest = Sha256::new()
        .chain_update(nanos.to_le_bytes())
        .chain_update(seq.to_le_bytes())
        .finalize();
    hex::encode(&digest[..8])
}

/// The request feed behind `/requests.json`; `server::WiredFeed` adds the log and direct rows.
#[async_trait]
pub trait FeedApi: Send + Sync {
    /// The in-flight rows and recent ring.
    fn rows(&self) -> &RequestFeed;
    fn write_log(&self, _entry: &Value) {}
    async fn direct_report(&self) -> Value {
        json!({})
    }
}

impl FeedApi for RequestFeed {
    fn rows(&self) -> &RequestFeed {
        self
    }
}

fn superuser_key_options(client_keys: Option<&ClientKeyStore>) -> Vec<Value> {
    let mut out = vec![json!({ "id": "su", "name": "Superuser / Local" })];
    if let Some(store) = client_keys {
        for rec in store.list() {
            let label = if rec.is_active() {
                rec.name
            } else {
                format!("{} (revoked)", rec.name)
            };
            out.push(json!({ "id": rec.id, "name": label }));
        }
    }
    out
}

async fn requests_report(
    feed: &dyn FeedApi,
    limit: usize,
    filter_key_id: Option<&str>,
    client_keys: Option<&ClientKeyStore>,
) -> Value {
    let now = round_dp(unix_now_s(), 3);
    let (snap, direct) = match filter_key_id {
        Some(kid) => {
            let direct = if kid == "su" {
                feed.direct_report().await
            } else {
                json!({})
            };
            (feed.rows().snapshot_for_key(limit, kid), direct)
        }
        None => (feed.rows().snapshot(limit), feed.direct_report().await),
    };
    json!({
        "now": now,
        "inflight": snap.inflight,
        "recent": snap.recent,
        "seeded": snap.seeded,
        "direct": direct,
        "api_key_id": filter_key_id,
        "api_keys": superuser_key_options(client_keys),
    })
}

fn requests_report_for_key(feed: &dyn FeedApi, limit: usize, api_key_id: &str) -> Value {
    let now = round_dp(unix_now_s(), 3);
    let snap = feed.rows().snapshot_for_key(limit, api_key_id);
    json!({
        "now": now,
        "inflight": snap.inflight,
        "recent": snap.recent,
        "seeded": 0,
        "direct": {},
        "api_key_id": api_key_id,
        "api_keys": [],
    })
}

/// Filtered, non-blocking completion report forwarded to the solver `t_p0` estimator.
#[derive(Debug, Clone, PartialEq)]
pub struct SolverCompletionReport {
    pub ts: f64,
    pub backend_name: String,
    pub model: Option<String>,
    pub prompt_tokens: u64,
    pub cached_tokens: u64,
    pub ttft_ms: f64,
    pub fetch_ms: f64,
    pub admission_hold_ms: f64,
}

/// Non-blocking callback invoked on clean POST completion for solver `t_p0` estimation.
pub type SolverCompletionHook = Arc<dyn Fn(SolverCompletionReport) + Send + Sync>;

/// Shared state held by the Hyper HTTP/1.1 proxy server.
pub struct ProxyState {
    pub router: Arc<Router>,
    pub sampler: Option<Arc<dyn SamplerApi>>,
    pub display: Option<Arc<dyn DisplayApi>>,
    pub cluster: Arc<dyn ClusterApi>,
    pub feed: Arc<dyn FeedApi>,
    pub stats_store: Option<Arc<StatsStore>>,
    pub sidecar: Option<Arc<SidecarPool>>,
    pub client_keys: Option<Arc<ClientKeyStore>>,
    pub backend_api_key: Option<String>,
    pub solver_completion: Option<SolverCompletionHook>,
    pub priority_gate: Arc<PriorityGate>,
    pub cache_anomaly: Arc<std::sync::Mutex<CacheAnomalyTracker>>,
    pub read_timeout: Duration,
    pub prompt_tail_chars: usize,
}

impl ProxyState {
    pub fn new(router: Arc<Router>) -> Self {
        Self {
            router,
            sampler: None,
            display: None,
            cluster: Arc::new(NoopCluster),
            feed: Arc::new(RequestFeed::default()),
            stats_store: None,
            sidecar: None,
            client_keys: None,
            backend_api_key: None,
            solver_completion: None,
            priority_gate: Arc::new(PriorityGate::new(DEFAULT_LOW_PRIORITY_YIELD)),
            cache_anomaly: Arc::new(std::sync::Mutex::new(CacheAnomalyTracker::default())),
            read_timeout: Duration::from_secs(3600),
            prompt_tail_chars: PROMPT_TAIL_CHARS,
        }
    }

    pub fn with_client_keys(mut self, client_keys: Arc<ClientKeyStore>) -> Self {
        self.client_keys = Some(client_keys);
        self
    }

    pub fn with_backend_api_key(mut self, key: String) -> Self {
        self.backend_api_key = Some(key);
        self
    }

    /// Upstream backend credential: `cluster.backend_api_key_file` if set, else the router key.
    pub fn upstream_api_key(&self) -> Option<&str> {
        self.backend_api_key
            .as_deref()
            .filter(|k| !k.is_empty())
            .or_else(|| self.router.api_key())
    }

    /// Resolve the caller's principal (Open, Superuser, scoped Client, or Denied).
    pub fn authenticate(&self, client_ip: IpAddr, headers: &HeaderMap) -> AuthPrincipal {
        authenticate_request(
            client_ip,
            headers,
            self.router.api_key(),
            self.client_keys.as_deref(),
        )
    }

    pub fn with_solver_completion(mut self, hook: SolverCompletionHook) -> Self {
        self.solver_completion = Some(hook);
        self
    }

    pub fn with_sidecar(mut self, sidecar: Arc<SidecarPool>) -> Self {
        self.sidecar = Some(sidecar);
        self
    }

    pub fn with_stats_store(mut self, stats_store: Arc<StatsStore>) -> Self {
        self.stats_store = Some(stats_store);
        self
    }

    pub fn with_sampler(mut self, sampler: Arc<dyn SamplerApi>) -> Self {
        self.sampler = Some(sampler);
        self
    }

    pub fn with_display(mut self, display: Arc<dyn DisplayApi>) -> Self {
        self.display = Some(display);
        self
    }

    pub fn with_cluster(mut self, cluster: Arc<dyn ClusterApi>) -> Self {
        self.cluster = cluster;
        self
    }

    pub fn with_feed(mut self, feed: Arc<dyn FeedApi>) -> Self {
        self.feed = feed;
        self
    }

    pub fn with_read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = timeout;
        self
    }

    pub fn with_prompt_tail_chars(mut self, chars: usize) -> Self {
        self.prompt_tail_chars = chars;
        self
    }
}

/// Loopback callers, or remote callers presenting the router API key.
pub fn feed_allowed(client_ip: IpAddr, headers: &HeaderMap, api_key: Option<&str>) -> bool {
    crate::feed::auth::feed_allowed(&client_ip.to_string(), headers, api_key)
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let hex = |i: usize| bytes.get(i).and_then(|&b| (b as char).to_digit(16));
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match (bytes[i], hex(i + 1), hex(i + 2)) {
            (b'%', Some(hi), Some(lo)) => {
                out.push((hi * 16 + lo) as u8);
                i += 3;
            }
            (b, ..) => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn posix_normpath(path: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for seg in path.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            s => parts.push(s),
        }
    }
    format!("/{}", parts.join("/"))
}

/// True when `path`, percent-decoded and case-folded, is `root` or below it, either as written or
/// after dot segments collapse.
fn is_under(path: &str, root: &str) -> bool {
    let decoded = percent_decode(path).to_ascii_lowercase();
    let collapsed = format!("/{}", decoded.trim_start_matches('/'));
    let root_slash = format!("{root}/");
    [posix_normpath(&collapsed), collapsed]
        .iter()
        .any(|p| p == root || p.starts_with(&root_slash))
}

fn is_browser_asset(path: &str) -> bool {
    matches!(path, "/favicon" | "/robots.txt" | "/dashboard/favicon.ico")
        || path.starts_with("/favicon.")
        || path.starts_with("/apple-touch-icon")
        || path.starts_with("/.well-known/")
}

/// First occurrence of `key` in the query string; an empty value counts as absent.
fn query_param(query: &str, key: &str) -> Option<String> {
    let decode = |s: &str| percent_decode(&s.replace('+', " "));
    query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
        .find(|(k, _)| decode(k) == key)
        .map(|(_, v)| decode(v))
        .filter(|v| !v.is_empty())
}

fn reply(status: StatusCode, ctype: &str, body: impl Into<Bytes>) -> Response<ProxyBody> {
    let body = body.into();
    let ctype = HeaderValue::from_str(ctype)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, ctype)
        .header(header::CONTENT_LENGTH, body.len())
        .body(full_body(body))
        .expect("valid reply")
}

fn json_reply(status: StatusCode, val: &Value) -> Response<ProxyBody> {
    let body = serde_json::to_vec(val).unwrap_or_else(|_| b"{}".to_vec());
    reply(status, "application/json", body)
}

/// Whether `If-None-Match` names `etag`, compared weakly (RFC 9110 §13.1.2). `*` counts only as
/// a whole field value, and a list is read tag by quoted tag, so commas inside quotes are data.
fn if_none_match(headers: &HeaderMap, etag: &str) -> bool {
    let opaque = etag.strip_prefix("W/").unwrap_or(etag);
    headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| v.trim() == "*" || entity_tags(v).any(|tag| tag == opaque))
}

/// The quoted opaque tags of an entity-tag list, ending at the first malformed member.
fn entity_tags(list: &str) -> impl Iterator<Item = &str> {
    let skip = |s: &str| s.len() - s.trim_start_matches([' ', '\t', ',']).len();
    let mut rest = list;
    std::iter::from_fn(move || {
        rest = &rest[skip(rest)..];
        let tag = rest.strip_prefix("W/").unwrap_or(rest);
        let end = tag.strip_prefix('"')?.find('"')? + 2;
        let (tag, after) = tag.split_at(end);
        let after = after.trim_start_matches([' ', '\t']);
        rest = if after.starts_with(',') { after } else { "" };
        (after.is_empty() || after.starts_with(',')).then_some(tag)
    })
}

/// JSON reply for the routes the dashboard polls: a 200 tagged with a weak ETag of its bytes, or
/// an empty 304 when `If-None-Match` shows the caller holds them. The body depends on the
/// caller's credentials, so shared caches must not reuse it.
fn polled_json_reply(headers: &HeaderMap, val: &Value) -> Response<ProxyBody> {
    let body = serde_json::to_vec(val).unwrap_or_else(|_| b"{}".to_vec());
    let etag = format!("W/\"{:08x}-{}\"", crc32fast::hash(&body), body.len());
    let mut resp = if if_none_match(headers, &etag) {
        empty_reply(StatusCode::NOT_MODIFIED)
    } else {
        reply(StatusCode::OK, "application/json", body)
    };
    if let Ok(hv) = HeaderValue::from_str(&etag) {
        resp.headers_mut().insert(header::ETAG, hv);
    }
    let resp = with_header(resp, header::VARY, "authorization, x-api-key");
    with_header(resp, header::CACHE_CONTROL, "private, no-cache")
}

fn error_reply(status: StatusCode, error: impl serde::Serialize) -> Response<ProxyBody> {
    json_reply(status, &json!({"error": error}))
}

fn unauthorized() -> Response<ProxyBody> {
    error_reply(StatusCode::UNAUTHORIZED, "unauthorized")
}

fn forbidden(msg: impl serde::Serialize) -> Response<ProxyBody> {
    error_reply(StatusCode::FORBIDDEN, msg)
}

fn deny_dashboard(principal: &AuthPrincipal) -> Response<ProxyBody> {
    if principal.is_denied() {
        unauthorized()
    } else {
        forbidden("dashboard privilege required")
    }
}

fn deny_superuser(principal: &AuthPrincipal) -> Response<ProxyBody> {
    if principal.is_denied() {
        unauthorized()
    } else {
        forbidden("superuser API key required")
    }
}

/// Strip active per-user sessions from `/backends.json` for non-su dashboard callers.
fn backends_for_client(mut snap: Value) -> Value {
    if let Some(backends) = snap.get_mut("backends").and_then(Value::as_object_mut) {
        for b in backends.values_mut() {
            if let Some(obj) = b.as_object_mut() {
                obj.insert("sessions".to_string(), json!([]));
            }
        }
    }
    snap
}

/// Filter `/v1/models` `data` entries to the client key's model allowlist when non-empty.
fn filter_models_json(mut val: Value, rights: &KeyRights) -> Value {
    if rights.models.is_empty() {
        return val;
    }
    if let Some(arr) = val.get_mut("data").and_then(Value::as_array_mut) {
        arr.retain(|item| {
            let id = item.get("id").and_then(Value::as_str);
            rights.allows_model(id)
        });
    }
    val
}

/// Attach human-readable key names onto `/stats/history.json` `by_key` and `filter_options.api_keys`.
fn enrich_by_key_names(report: &mut Value, client_keys: Option<&ClientKeyStore>) {
    let names = client_keys.map(ClientKeyStore::name_map);
    let label_for = |kid: &str| -> String {
        if kid == "su" {
            "Superuser / Local".to_string()
        } else if let Some(rec) = names.as_ref().and_then(|m| m.get(kid)) {
            if rec.is_active() {
                rec.name.clone()
            } else {
                format!("{} (revoked)", rec.name)
            }
        } else {
            kid.to_string()
        }
    };
    if let Some(rows) = report.get_mut("by_key").and_then(Value::as_array_mut) {
        for row in rows {
            if let Some(obj) = row.as_object_mut() {
                let kid = obj
                    .get("api_key_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                obj.insert("name".to_string(), Value::String(label_for(&kid)));
            }
        }
    }
    if let Some(opts) = report
        .get_mut("filter_options")
        .and_then(Value::as_object_mut)
    {
        let mut seen = std::collections::HashSet::new();
        let mut enriched: Vec<Value> = Vec::new();
        if let Some(arr) = opts.get("api_keys").and_then(Value::as_array) {
            for item in arr {
                let Some(kid) = item.get("id").and_then(Value::as_str) else {
                    continue;
                };
                if seen.insert(kid.to_string()) {
                    let reqs = item.get("requests").and_then(Value::as_i64).unwrap_or(0);
                    enriched.push(json!({
                        "id": kid,
                        "name": label_for(kid),
                        "requests": reqs,
                    }));
                }
            }
        }
        if let Some(store) = client_keys {
            for rec in store.list() {
                if seen.insert(rec.id.clone()) {
                    enriched.push(json!({
                        "id": rec.id,
                        "name": label_for(&rec.id),
                        "requests": 0,
                    }));
                }
            }
        }
        opts.insert("api_keys".to_string(), Value::Array(enriched));
    }
}

fn with_header(
    mut resp: Response<ProxyBody>,
    name: HeaderName,
    value: &'static str,
) -> Response<ProxyBody> {
    resp.headers_mut()
        .insert(name, HeaderValue::from_static(value));
    resp
}

fn closing(resp: Response<ProxyBody>) -> Response<ProxyBody> {
    with_header(resp, header::CONNECTION, "close")
}

fn empty_reply(status: StatusCode) -> Response<ProxyBody> {
    let mut resp = Response::new(empty_body());
    *resp.status_mut() = status;
    resp
}

fn not_found_reply() -> Response<ProxyBody> {
    error_reply(StatusCode::NOT_FOUND, "not found")
}

fn method_not_allowed_reply(allowed: &[&str]) -> Response<ProxyBody> {
    let mut resp = error_reply(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
    if let Ok(hv) = HeaderValue::from_str(&allowed.join(", ")) {
        resp.headers_mut().insert(header::ALLOW, hv);
    }
    resp
}

fn route_allowed_methods(path: &str) -> Option<&'static [&'static str]> {
    match path {
        "/"
        | "/health"
        | "/auth/me"
        | "/router.json"
        | "/stats.json"
        | "/stats/history.json"
        | "/requests.json"
        | "/backends.json"
        | "/metrics.json"
        | "/dashboard"
        | "/display/state.json"
        | "/display/frame.png"
        | "/display/frame.rgb" => Some(&["GET"]),
        "/admin/keys" => Some(&["GET", "POST"]),
        "/display/select"
        | "/display/mirror"
        | "/layout"
        | "/ingest"
        | "/cluster/mode"
        | "/cluster/lease"
        | "/cluster/sleep"
        | "/requests/cancel" => Some(&["POST"]),
        _ if path.starts_with("/admin/keys/") && path.ends_with("/revoke") => Some(&["POST"]),
        _ if path.starts_with("/admin/keys/") => Some(&["PATCH", "DELETE"]),
        _ if path.starts_with("/dashboard/") => Some(&["GET"]),
        _ => None,
    }
}

/// 405 for a known route, 404 otherwise.
fn unmatched(path: &str) -> Response<ProxyBody> {
    route_allowed_methods(path).map_or_else(not_found_reply, method_not_allowed_reply)
}

fn serve_dashboard(path: &str) -> Response<ProxyBody> {
    let raw = match path {
        "/dashboard" | "/dashboard/" => "index.html",
        _ => match path.strip_prefix("/dashboard/") {
            Some(rel) => rel,
            None => return not_found_reply(),
        },
    };
    let rel = percent_decode(raw);
    if [raw, rel.as_str()].iter().any(|s| s.contains(['\\', '\0']))
        || rel.split('/').any(|seg| matches!(seg, "" | "." | ".."))
    {
        return not_found_reply();
    }
    let script = "application/javascript; charset=utf-8";
    let (body, ctype) = match rel.as_str() {
        "index.html" => (DASHBOARD_INDEX_HTML, "text/html; charset=utf-8"),
        "app.js" => (DASHBOARD_APP_JS, script),
        "rgl-core.js" => (DASHBOARD_RGL_CORE_JS, script),
        "style.css" => (DASHBOARD_STYLE_CSS, "text/css; charset=utf-8"),
        "favicon.ico" => return empty_reply(StatusCode::NO_CONTENT),
        _ => return not_found_reply(),
    };
    reply(StatusCode::OK, ctype, body)
}

/// Collect a body under a size cap and a deadline. The error is the reply status and message.
async fn collect_body(
    body: Incoming,
    max: usize,
    timeout: Duration,
) -> Result<Bytes, (StatusCode, &'static str)> {
    match tokio::time::timeout(timeout, Limited::new(body, max).collect()).await {
        Ok(Ok(c)) => Ok(c.to_bytes()),
        Ok(Err(e)) if e.is::<http_body_util::LengthLimitError>() => {
            Err((StatusCode::PAYLOAD_TOO_LARGE, "request body too large"))
        }
        Ok(Err(_)) => Err((StatusCode::BAD_REQUEST, "failed reading request body")),
        Err(_) => Err((StatusCode::REQUEST_TIMEOUT, "request body timeout")),
    }
}

async fn read_json_control_body(
    req: Request<Incoming>,
) -> Result<Map<String, Value>, Box<Response<ProxyBody>>> {
    let keep = |msg: &str| Box::new(error_reply(StatusCode::BAD_REQUEST, msg));
    let close = |status, msg: &str| Box::new(closing(error_reply(status, msg)));
    if req.headers().contains_key(header::TRANSFER_ENCODING) {
        return Err(close(StatusCode::BAD_REQUEST, "chunked body not supported"));
    }
    match content_length(req.headers()) {
        Some(cl) if cl > MAX_CONTROL_JSON_BYTES as u64 => {
            return Err(close(StatusCode::BAD_REQUEST, "invalid content length"));
        }
        Some(1..) => {}
        _ => return Err(keep("invalid content length")),
    }
    let bytes = collect_body(
        req.into_body(),
        MAX_CONTROL_JSON_BYTES,
        CONTROL_BODY_TIMEOUT,
    )
    .await
    .map_err(|(status, msg)| match status {
        StatusCode::REQUEST_TIMEOUT => close(status, msg),
        _ => close(StatusCode::BAD_REQUEST, "invalid json"),
    })?;
    match serde_json::from_slice::<Value>(&bytes) {
        Ok(Value::Object(map)) => Ok(map),
        Ok(_) => Err(keep("expected json object")),
        Err(_) => Err(keep("invalid json")),
    }
}

/// Read a proxied request body, rejecting chunked uploads and enforcing size and read timeout.
async fn read_request_body(
    method: &Method,
    headers: &HeaderMap,
    body: Incoming,
    timeout: Duration,
) -> Result<Bytes, (StatusCode, &'static str)> {
    if matches!(*method, Method::POST | Method::PUT | Method::PATCH)
        && headers.contains_key(header::TRANSFER_ENCODING)
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "chunked request body not supported",
        ));
    }
    if headers.contains_key(header::CONTENT_LENGTH) {
        match content_length(headers) {
            None => return Err((StatusCode::BAD_REQUEST, "invalid content length")),
            Some(cl) if cl > MAX_REQUEST_BODY_BYTES as u64 => {
                return Err((StatusCode::PAYLOAD_TOO_LARGE, "request body too large"));
            }
            Some(_) => {}
        }
    }
    collect_body(body, MAX_REQUEST_BODY_BYTES, timeout).await
}

async fn handle_display_route(
    req: Request<Incoming>,
    path: &str,
    client_ip: IpAddr,
    state: &ProxyState,
) -> Response<ProxyBody> {
    let Some(display) = state.display.as_ref() else {
        return not_found_reply();
    };
    let principal = state.authenticate(client_ip, req.headers());
    let is_feed_caller = feed_allowed(client_ip, req.headers(), state.router.api_key());

    if req.method() == Method::GET {
        if !principal.can_dashboard() {
            return deny_dashboard(&principal);
        }
        let layout = query_param(req.uri().query().unwrap_or(""), "layout");
        let layout = layout.as_deref();
        let frame = match path {
            "/display/state.json" => {
                return polled_json_reply(req.headers(), &display.state(principal.is_superuser()));
            }
            "/display/frame.png" => display
                .frame_png(layout)
                .map(|b| reply(StatusCode::OK, "image/png", b)),
            "/display/frame.rgb" => display
                .frame_rgb(layout)
                .map(|b| reply(StatusCode::OK, "application/octet-stream", b)),
            _ => return unmatched(path),
        };
        return frame.unwrap_or_else(|err| error_reply(StatusCode::BAD_REQUEST, err));
    }
    if req.method() != Method::POST {
        return unmatched(path);
    }

    let has_ingest_key = || {
        let offered = req.headers().get("x-api-key").and_then(|v| v.to_str().ok());
        check_api_key(offered, display.ingest_key().as_deref())
    };
    let authorized = match path {
        "/display/select" => is_feed_caller || has_ingest_key(),
        "/layout" | "/ingest" => has_ingest_key(),
        "/display/mirror" => is_feed_caller,
        _ => return unmatched(path),
    };
    if !authorized {
        return unauthorized();
    }
    let payload = match read_json_control_body(req).await {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let result = match path {
        "/ingest" => display
            .ingest(&Value::Object(payload))
            .map(|()| json!({"ok": true})),
        "/display/mirror" => match payload.get("enabled").and_then(Value::as_bool) {
            Some(enabled) => Ok(display.set_mirror(enabled)),
            None => Err("expected boolean enabled".to_string()),
        },
        _ => match payload.get("layout").and_then(Value::as_str) {
            Some(layout) => display.select(layout),
            None => Err("expected string layout".to_string()),
        },
    };
    match result {
        Ok(val) => json_reply(StatusCode::OK, &val),
        Err(err) => error_reply(StatusCode::BAD_REQUEST, err),
    }
}

async fn handle_node_metrics(node: &str, allowed: bool, state: &ProxyState) -> Response<ProxyBody> {
    let (status, data, ctype) = match state.cluster.node_metrics_override(node).await {
        Some(overridden) => overridden,
        None => {
            let Some(backend) = state.router.backend_by_box(node) else {
                let body = json!({"error": "unknown node", "node": node});
                return json_reply(StatusCode::NOT_FOUND, &body);
            };
            let fetched =
                fetch_metrics(&backend, state.router.api_key(), Duration::from_secs(2)).await;
            if fetched.0 == 502 {
                let body = json!({"error": "down", "node": node});
                return json_reply(StatusCode::SERVICE_UNAVAILABLE, &body);
            }
            fetched
        }
    };
    reply(
        StatusCode::from_u16(status).unwrap_or(StatusCode::OK),
        &ctype,
        metrics_for_caller(&data, allowed),
    )
}

async fn history_report(
    query: &str,
    principal: &AuthPrincipal,
    state: &ProxyState,
) -> Response<ProxyBody> {
    let Some(store) = state.stats_store.as_ref() else {
        return error_reply(StatusCode::SERVICE_UNAVAILABLE, "stats store disabled");
    };
    let window = query_param(query, "window");
    let Some(window) = StatsWindow::parse(window.as_deref().unwrap_or("7d")) else {
        return error_reply(
            StatusCode::BAD_REQUEST,
            "invalid window; expected one of 5m, 15m, 1h, 8h, 1d, 7d, 30d, 90d, 365d, lifetime",
        );
    };
    let opt = |k: &str| {
        query_param(query, k)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };
    let flag = |k: &str| {
        query_param(query, k)
            .is_some_and(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
    };
    let (api_key_id, scoped_to_key) = match principal.client_identity() {
        Some(client) => (Some(client.id.clone()), true),
        None => (opt("api_key_id"), false),
    };
    let query = HistoryQuery {
        window,
        model: opt("model"),
        model_missing: flag("model_missing"),
        swarm: opt("swarm"),
        member: opt("member"),
        member_missing: flag("member_missing"),
        session: opt("session"),
        api_key_id,
        scoped_to_key,
        now: unix_now_s(),
    };
    match store.query_history(query).await {
        Ok(mut report) => {
            if !scoped_to_key {
                enrich_by_key_names(&mut report, state.client_keys.as_deref());
            }
            json_reply(StatusCode::OK, &report)
        }
        Err(err) => error_reply(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

fn handle_auth_me(principal: &AuthPrincipal, state: &ProxyState) -> Response<ProxyBody> {
    let keys_enabled = state.client_keys.is_some();
    match principal {
        AuthPrincipal::Denied => unauthorized(),
        AuthPrincipal::Open => json_reply(
            StatusCode::OK,
            &json!({
                "role": "open",
                "rights": { "inference": true, "dashboard": true, "admin": true },
                "keys_enabled": keys_enabled,
            }),
        ),
        AuthPrincipal::Superuser => json_reply(
            StatusCode::OK,
            &json!({
                "role": "su",
                "rights": { "inference": true, "dashboard": true, "admin": true },
                "keys_enabled": keys_enabled,
            }),
        ),
        AuthPrincipal::Client(id) => json_reply(
            StatusCode::OK,
            &json!({
                "role": "client",
                "id": id.id,
                "name": id.name,
                "prefix": id.prefix,
                "rights": id.rights,
                "keys_enabled": false,
            }),
        ),
    }
}

/// Answer a locally served GET route, or `None` to proxy it.
async fn handle_local_get(
    headers: &HeaderMap,
    path: &str,
    query: &str,
    client_ip: IpAddr,
    state: &ProxyState,
) -> Option<Response<ProxyBody>> {
    let principal = state.authenticate(client_ip, headers);
    Some(match path {
        "/" => {
            let resp = with_header(
                empty_reply(StatusCode::FOUND),
                header::LOCATION,
                "/dashboard",
            );
            with_header(resp, header::CONTENT_LENGTH, "0")
        }
        "/health" => {
            let now = unix_now_s();
            let anomaly_groups = state
                .cache_anomaly
                .lock()
                .map(|mut t| t.active_group_names(now))
                .unwrap_or_default();
            if state.router.any_healthy().await {
                let mut body = json!({"status": "ok"});
                if !anomaly_groups.is_empty() {
                    body["cache_anomaly"] = json!(true);
                    body["cache_anomaly_groups"] = json!(anomaly_groups);
                }
                json_reply(StatusCode::OK, &body)
            } else {
                let body = json!({"status": "no backend"});
                json_reply(StatusCode::SERVICE_UNAVAILABLE, &body)
            }
        }
        "/auth/me" => handle_auth_me(&principal, state),
        "/dashboard" => serve_dashboard(path),
        _ if path.starts_with("/dashboard/") => serve_dashboard(path),
        _ if is_browser_asset(path) => empty_reply(StatusCode::NO_CONTENT),
        "/router.json" if !principal.is_superuser() => deny_superuser(&principal),
        "/router.json" => {
            state.cluster.scan_drains();
            let mut report = state.router.report(state.cluster.as_ref());
            if let Some(sc) = &state.sidecar {
                report["sidecar"] = sc.report();
            }
            if let Some(load) = state.display.as_ref().and_then(|d| d.load_5m_summary()) {
                report["load_5m"] = load;
            }
            json_reply(StatusCode::OK, &report)
        }
        "/stats.json" if !principal.can_dashboard() => deny_dashboard(&principal),
        "/stats.json" => {
            let mut report = state.router.stats(state.cluster.as_ref()).await;
            if principal.is_superuser() {
                if let Some(detail) = state.cluster.cluster_solver_detail() {
                    if let Some(cluster_obj) =
                        report.get_mut("cluster").and_then(Value::as_object_mut)
                    {
                        cluster_obj.insert("solver".to_string(), detail);
                    }
                }
            }
            if let Some(load) = state.display.as_ref().and_then(|d| d.load_5m_summary()) {
                report["load_5m"] = load;
            }
            report["priority"] = state.priority_gate.stats();
            let cache_anomaly = state
                .cache_anomaly
                .lock()
                .map(|mut t| t.snapshot(unix_now_s(), principal.is_superuser()))
                .unwrap_or_else(|_| json!({"active": false}));
            if let Some(obj) = report.as_object_mut() {
                obj.insert("cache_anomaly".to_string(), cache_anomaly);
            }
            polled_json_reply(headers, &report)
        }
        "/stats/history.json" if !principal.can_dashboard() => deny_dashboard(&principal),
        "/stats/history.json" => history_report(query, &principal, state).await,
        "/requests.json" if !principal.can_dashboard() => deny_dashboard(&principal),
        "/requests.json" => {
            let limit = query_param(query, "limit")
                .and_then(|s| s.parse::<isize>().ok())
                .map_or(FEED_DEFAULT_LIMIT, |v| {
                    v.clamp(0, FEED_MAX as isize) as usize
                });
            let report = match principal.client_identity() {
                Some(client) => requests_report_for_key(state.feed.as_ref(), limit, &client.id),
                None => {
                    let key_filter = query_param(query, "api_key_id")
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty());
                    requests_report(
                        state.feed.as_ref(),
                        limit,
                        key_filter.as_deref(),
                        state.client_keys.as_deref(),
                    )
                    .await
                }
            };
            polled_json_reply(headers, &report)
        }
        "/backends.json" if !principal.can_dashboard() => deny_dashboard(&principal),
        "/backends.json" => match &state.sampler {
            Some(sampler) => {
                let snap = if principal.client_identity().is_some() {
                    backends_for_client(sampler.snapshot())
                } else {
                    sampler.snapshot()
                };
                polled_json_reply(headers, &snap)
            }
            None => error_reply(StatusCode::SERVICE_UNAVAILABLE, "sampler unavailable"),
        },
        "/metrics.json" => {
            let has_ingest_key = || {
                let offered = headers.get("x-api-key").and_then(|v| v.to_str().ok());
                check_api_key(
                    offered,
                    state
                        .display
                        .as_ref()
                        .and_then(|d| d.ingest_key())
                        .as_deref(),
                )
            };
            if !principal.is_superuser() && !has_ingest_key() {
                deny_superuser(&principal)
            } else {
                let node = query_param(query, "node")?;
                handle_node_metrics(&node, principal.is_superuser(), state).await
            }
        }
        _ => return None,
    })
}

fn verify_same_origin(headers: &HeaderMap) -> Result<(), (StatusCode, &'static str)> {
    let text = |name: HeaderName| headers.get(name).and_then(|v| v.to_str().ok());
    let blocked = Err((StatusCode::FORBIDDEN, "cross-origin request blocked"));
    if let Some(sfs) = headers.get("sec-fetch-site") {
        let same = sfs.to_str().is_ok_and(|s| {
            let s = s.trim().to_ascii_lowercase();
            s == "same-origin" || s == "none"
        });
        if !same {
            return blocked;
        }
    }
    if headers.contains_key(header::ORIGIN) {
        let authority = text(header::ORIGIN)
            .map(str::trim)
            .and_then(|o| {
                o.strip_prefix("http://")
                    .or_else(|| o.strip_prefix("https://"))
            })
            .map(|rest| rest.trim_end_matches('/'));
        let host = text(header::HOST).map(str::trim).filter(|h| !h.is_empty());
        if !matches!((authority, host), (Some(a), Some(h)) if a.eq_ignore_ascii_case(h)) {
            return blocked;
        }
    }
    Ok(())
}

fn verify_control_post_origin(headers: &HeaderMap) -> Result<(), (StatusCode, &'static str)> {
    let text = |name: HeaderName| headers.get(name).and_then(|v| v.to_str().ok());
    let media_type = text(header::CONTENT_TYPE).map(|ct| {
        ct.split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase()
    });
    if media_type.as_deref() != Some("application/json") {
        return Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected application/json content-type",
        ));
    }
    verify_same_origin(headers)
}

/// Authorize a `/cluster/*` or `/admin/*` control mutation (superuser only, same origin)
/// and read its JSON object. The error is the reply to send.
async fn authorized_control_body(
    req: Request<Incoming>,
    client_ip: IpAddr,
    state: &ProxyState,
) -> Result<Map<String, Value>, Box<Response<ProxyBody>>> {
    let principal = state.authenticate(client_ip, req.headers());
    if !principal.is_superuser() {
        return Err(Box::new(deny_superuser(&principal)));
    }
    if let Err((status, msg)) = verify_control_post_origin(req.headers()) {
        return Err(Box::new(error_reply(status, msg)));
    }
    read_json_control_body(req).await
}

fn parse_key_rights_patch(raw: &Value, base: KeyRights) -> Result<KeyRights, String> {
    let Some(obj) = raw.as_object() else {
        return Err("expected rights object".to_string());
    };
    let mut rights = base;
    if let Some(v) = obj.get("inference") {
        rights.inference = v
            .as_bool()
            .ok_or_else(|| "rights.inference must be a boolean".to_string())?;
    }
    if let Some(v) = obj.get("dashboard") {
        rights.dashboard = v
            .as_bool()
            .ok_or_else(|| "rights.dashboard must be a boolean".to_string())?;
    }
    if let Some(v) = obj.get("models") {
        let Some(arr) = v.as_array() else {
            return Err("rights.models must be an array of strings".to_string());
        };
        let mut models = Vec::with_capacity(arr.len());
        for item in arr {
            let s = item
                .as_str()
                .ok_or_else(|| "rights.models entries must be strings".to_string())?;
            models.push(s.to_string());
        }
        rights.models = models;
    }
    Ok(rights.normalized())
}

async fn handle_admin_keys(
    req: Request<Incoming>,
    path: &str,
    client_ip: IpAddr,
    state: &ProxyState,
) -> Response<ProxyBody> {
    let principal = state.authenticate(client_ip, req.headers());
    if !principal.is_superuser() {
        return deny_superuser(&principal);
    }
    let method = req.method().clone();
    if path == "/admin/keys" && method == Method::GET {
        let Some(store) = state.client_keys.as_ref() else {
            return json_reply(StatusCode::OK, &json!({ "enabled": false, "keys": [] }));
        };
        let mut usage_map: std::collections::HashMap<String, Value> =
            std::collections::HashMap::new();
        if let Some(stats) = state.stats_store.as_ref() {
            let q = HistoryQuery {
                window: StatsWindow::Lifetime,
                model: None,
                model_missing: false,
                swarm: None,
                member: None,
                member_missing: false,
                session: None,
                api_key_id: None,
                scoped_to_key: false,
                now: unix_now_s(),
            };
            if let Ok(rep) = stats.query_history(q).await {
                if let Some(arr) = rep.get("by_key").and_then(Value::as_array) {
                    for row in arr {
                        if let Some(kid) = row.get("api_key_id").and_then(Value::as_str) {
                            usage_map.insert(kid.to_string(), row.clone());
                        }
                    }
                }
            }
        }
        let rows: Vec<Value> = store
            .list()
            .into_iter()
            .map(|rec| {
                let mut item = rec.to_public_json();
                let usage = usage_map.remove(&rec.id).unwrap_or(Value::Null);
                item["usage"] = usage;
                item
            })
            .collect();
        return json_reply(StatusCode::OK, &json!({ "enabled": true, "keys": rows }));
    }

    let Some(store) = state.client_keys.as_ref() else {
        return error_reply(
            StatusCode::SERVICE_UNAVAILABLE,
            "client_keys_file is not configured",
        );
    };

    if path == "/admin/keys" && method == Method::POST {
        let payload = match authorized_control_body(req, client_ip, state).await {
            Ok(p) => p,
            Err(resp) => return *resp,
        };
        let Some(name) = payload.get("name").and_then(Value::as_str) else {
            return error_reply(StatusCode::BAD_REQUEST, "expected string name");
        };
        let rights = match payload.get("rights") {
            None | Some(Value::Null) => KeyRights::default(),
            Some(v) => match parse_key_rights_patch(v, KeyRights::default()) {
                Ok(r) => r,
                Err(e) => return error_reply(StatusCode::BAD_REQUEST, e),
            },
        };
        return match store.allocate(name, rights) {
            Ok((rec, secret)) => {
                crate::util::emit_structured_log(&json!({
                    "ts": unix_now_s(),
                    "event": "client_key_allocated",
                    "caller": client_ip.to_string(),
                    "id": rec.id,
                    "name": rec.name,
                    "inference": rec.rights.inference,
                    "dashboard": rec.rights.dashboard,
                }));
                json_reply(
                    StatusCode::CREATED,
                    &json!({ "key": rec.to_public_json(), "secret": secret }),
                )
            }
            Err(err) => error_reply(StatusCode::BAD_REQUEST, err),
        };
    }

    let Some(rest) = path.strip_prefix("/admin/keys/") else {
        return unmatched(path);
    };

    if let Some(raw_id) = rest.strip_suffix("/revoke") {
        if method != Method::POST {
            return unmatched(path);
        }
        let id = percent_decode(raw_id);
        if id.is_empty() || id.contains('/') {
            return not_found_reply();
        }
        if let Err((status, msg)) = verify_control_post_origin(req.headers()) {
            return error_reply(status, msg);
        }
        return match store.revoke(&id) {
            Ok(rec) => {
                crate::util::emit_structured_log(&json!({
                    "ts": unix_now_s(),
                    "event": "client_key_revoked",
                    "caller": client_ip.to_string(),
                    "id": rec.id,
                    "name": rec.name,
                }));
                json_reply(StatusCode::OK, &json!({ "key": rec.to_public_json() }))
            }
            Err((code, err)) => {
                error_reply(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST), err)
            }
        };
    }

    let id = percent_decode(rest);
    if id.is_empty() || id.contains('/') {
        return not_found_reply();
    }

    if method == Method::PATCH {
        let payload = match authorized_control_body(req, client_ip, state).await {
            Ok(p) => p,
            Err(resp) => return *resp,
        };
        let new_name = match payload.get("name") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.as_str()),
            Some(_) => return error_reply(StatusCode::BAD_REQUEST, "expected string name"),
        };
        let existing_rights = store
            .name_map()
            .get(&id)
            .map(|r| r.rights.clone())
            .unwrap_or_default();
        let new_rights = match payload.get("rights") {
            None | Some(Value::Null) => None,
            Some(v) => match parse_key_rights_patch(v, existing_rights) {
                Ok(r) => Some(r),
                Err(e) => return error_reply(StatusCode::BAD_REQUEST, e),
            },
        };
        return match store.update(&id, new_name, new_rights) {
            Ok(rec) => {
                crate::util::emit_structured_log(&json!({
                    "ts": unix_now_s(),
                    "event": "client_key_updated",
                    "caller": client_ip.to_string(),
                    "id": rec.id,
                    "name": rec.name,
                    "inference": rec.rights.inference,
                    "dashboard": rec.rights.dashboard,
                }));
                json_reply(StatusCode::OK, &json!({ "key": rec.to_public_json() }))
            }
            Err((code, err)) => {
                error_reply(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST), err)
            }
        };
    }

    if method == Method::DELETE {
        if let Err((status, msg)) = verify_same_origin(req.headers()) {
            return error_reply(status, msg);
        }
        return match store.delete(&id) {
            Ok(rec) => {
                crate::util::emit_structured_log(&json!({
                    "ts": unix_now_s(),
                    "event": "client_key_deleted",
                    "caller": client_ip.to_string(),
                    "id": rec.id,
                    "name": rec.name,
                }));
                json_reply(StatusCode::OK, &json!({ "ok": true, "id": rec.id }))
            }
            Err((code, err)) => {
                error_reply(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST), err)
            }
        };
    }

    unmatched(path)
}

async fn handle_cluster_mode(
    req: Request<Incoming>,
    client_ip: IpAddr,
    state: &ProxyState,
) -> Response<ProxyBody> {
    let payload = match authorized_control_body(req, client_ip, state).await {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let Some(mode) = payload.get("mode").and_then(Value::as_str) else {
        return error_reply(StatusCode::BAD_REQUEST, "expected string mode");
    };
    match state.cluster.set_cluster_mode(mode) {
        Ok(res) => json_reply(StatusCode::OK, &res),
        Err((code, err)) => error_reply(
            StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST),
            err,
        ),
    }
}

async fn handle_cluster_sleep(req: Request<Incoming>, client_ip: IpAddr, state: &ProxyState) -> Response<ProxyBody> {
    let payload = match authorized_control_body(req, client_ip, state).await {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let Some(action) = payload.get("action").and_then(Value::as_str) else {
        return error_reply(StatusCode::BAD_REQUEST, "expected string action");
    };
    let node = match payload.get("node") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Some(Value::String(_)) => return error_reply(StatusCode::BAD_REQUEST, "expected non-empty string node"),
        Some(_) => return error_reply(StatusCode::BAD_REQUEST, "expected string node"),
    };
    let wait = match payload.get("wait") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return error_reply(StatusCode::BAD_REQUEST, "expected boolean wait"),
    };
    match state.cluster.control_sleep(action, node.as_deref(), wait).await {
        Ok(res) => json_reply(StatusCode::OK, &res),
        Err((code, err)) => error_reply(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST), err),
    }
}

async fn handle_request_cancel(
    req: Request<Incoming>,
    client_ip: IpAddr,
    state: &ProxyState,
) -> Response<ProxyBody> {
    let principal = state.authenticate(client_ip, req.headers());
    if !principal.can_dashboard() {
        return deny_dashboard(&principal);
    }
    if let Err((status, msg)) = verify_control_post_origin(req.headers()) {
        return error_reply(status, msg);
    }
    let payload = match read_json_control_body(req).await {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let has_all = payload.get("all").is_some();
    let has_id = payload.get("id").is_some();
    if has_all && has_id {
        return error_reply(
            StatusCode::BAD_REQUEST,
            "specify either id or all: true, not both",
        );
    }
    let cancel_all = match payload.get("all") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return error_reply(StatusCode::BAD_REQUEST, "expected boolean all"),
    };
    if cancel_all {
        if !principal.is_superuser() {
            return forbidden("only superuser keys may cancel all requests");
        }
        let cancelled = state.feed.rows().cancel_all();
        crate::util::emit_structured_log(&json!({
            "ts": unix_now_s(),
            "event": "requests_force_closed",
            "caller": client_ip.to_string(),
            "all": true,
            "cancelled": cancelled,
        }));
        return json_reply(StatusCode::OK, &json!({ "ok": true, "cancelled": cancelled }));
    }
    let Some(id) = payload
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return error_reply(
            StatusCode::BAD_REQUEST,
            "expected non-empty string id or all: true",
        );
    };
    let cancelled = match principal.client_identity() {
        Some(client) => match state.feed.rows().cancel_request_for_key(id, &client.id) {
            crate::feed::ScopedCancel::Cancelled => true,
            crate::feed::ScopedCancel::NotLive => false,
            crate::feed::ScopedCancel::Forbidden => {
                return forbidden("cannot cancel another caller's request");
            }
        },
        None => state.feed.rows().cancel_request(id),
    };
    if cancelled {
        crate::util::emit_structured_log(&json!({
            "ts": unix_now_s(),
            "event": "requests_force_closed",
            "caller": client_ip.to_string(),
            "id": id,
            "cancelled": 1,
        }));
        json_reply(StatusCode::OK, &json!({ "ok": true, "cancelled": 1, "id": id }))
    } else {
        error_reply(StatusCode::NOT_FOUND, format!("request {id} is not live"))
    }
}

async fn handle_cluster_lease(
    req: Request<Incoming>,
    client_ip: IpAddr,
    state: &ProxyState,
) -> Response<ProxyBody> {
    let payload = match authorized_control_body(req, client_ip, state).await {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let Some(action) = payload.get("action").and_then(Value::as_str) else {
        return error_reply(StatusCode::BAD_REQUEST, "expected string action");
    };
    if !matches!(action, "acquire" | "release") {
        return error_reply(
            StatusCode::BAD_REQUEST,
            "action must be \"acquire\" or \"release\"",
        );
    }
    let Some(node) = payload
        .get("node")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return error_reply(StatusCode::BAD_REQUEST, "expected non-empty string node");
    };
    let owner = match payload.get("owner") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return error_reply(StatusCode::BAD_REQUEST, "expected string owner"),
    };
    let duration_s = match payload.get("duration_s") {
        None | Some(Value::Null) => None,
        Some(v) => match v.as_u64() {
            Some(d) => Some(d),
            None => return error_reply(StatusCode::BAD_REQUEST, "expected integer duration_s"),
        },
    };
    let unload_model = match payload.get("unload_model") {
        None | Some(Value::Null) => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => return error_reply(StatusCode::BAD_REQUEST, "expected boolean unload_model"),
    };
    if action == "acquire" && !unload_model {
        return error_reply(
            StatusCode::BAD_REQUEST,
            "ds41-tp2x2.sh borrow always unloads models to free RAM",
        );
    }
    if action == "acquire" {
        if let Err(err) = crate::cluster::lease::validate_duration_s(duration_s) {
            return error_reply(StatusCode::BAD_REQUEST, err);
        }
        if !state.cluster.lease_enabled() {
            return error_reply(StatusCode::NOT_FOUND, "node leasing not enabled");
        }
        let Some(spec) = state
            .router
            .backend_by_name(node)
            .or_else(|| state.router.backend_by_box(node))
        else {
            return error_reply(StatusCode::BAD_REQUEST, format!("unknown node {node}"));
        };
        if state.cluster.sleeping_backends().contains(&spec.name) {
            if let Err((_, err)) = state.cluster.control_sleep("wake", Some(&spec.name), true).await {
                return error_reply(StatusCode::CONFLICT, format!("cannot lease {}: wake failed: {err}", spec.name));
            }
            if state.cluster.sleeping_backends().contains(&spec.name) {
                return error_reply(StatusCode::CONFLICT, format!("cannot lease {}: node did not wake in time", spec.name));
            }
        }
        if state.cluster.is_drained(&spec.name) {
            return error_reply(
                StatusCode::CONFLICT,
                format!("{} is already drained or leased", spec.name),
            );
        }
        if let Some(sc) = state.sidecar.as_ref().filter(|s| s.enabled()) {
            if let Err(err) = sc.reclaim_box_to_primary(&spec.name).await {
                return error_reply(
                    StatusCode::CONFLICT,
                    format!("sidecar unload failed: {err}"),
                );
            }
        }
    }

    let cluster = Arc::clone(&state.cluster);
    let action_owned = action.to_string();
    let node_owned = node.to_string();
    let res = tokio::task::spawn_blocking(move || {
        cluster.control_lease(
            &action_owned,
            &node_owned,
            owner.as_deref(),
            duration_s,
        )
    })
    .await;
    match res {
        Ok(Ok(val)) => json_reply(StatusCode::OK, &val),
        Ok(Err((code, err))) => error_reply(
            StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST),
            err,
        ),
        Err(err) => error_reply(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("lease task failed: {err}"),
        ),
    }
}

fn bearer_header(api_key: Option<&str>) -> Option<HeaderValue> {
    let key = api_key.map(str::trim).filter(|k| !k.is_empty())?;
    HeaderValue::from_str(&format!("Bearer {key}")).ok()
}

/// `Bearer <router key>` for a loopback caller that sent no credential of its own.
fn loopback_bearer(client_ip: IpAddr, api_key: Option<&str>) -> Option<HeaderValue> {
    if !is_loopback_ip(client_ip) {
        return None;
    }
    bearer_header(api_key)
}

fn build_fetch_auth_headers(
    req_headers: &HeaderMap,
    rid: &str,
    client_ip: IpAddr,
    upstream_api_key: Option<&str>,
    swap_upstream_key: bool,
) -> HeaderMap {
    let mut out = HeaderMap::new();
    if swap_upstream_key {
        if let Some(hv) = bearer_header(upstream_api_key) {
            out.insert(header::AUTHORIZATION, hv);
        }
    } else {
        for name in ["authorization", "x-api-key"] {
            if let Some(value) = req_headers.get(name) {
                out.insert(name, value.clone());
            }
        }
        if out.is_empty() {
            if let Some(hv) = loopback_bearer(client_ip, upstream_api_key) {
                out.insert(header::AUTHORIZATION, hv);
            }
        }
    }
    if let Ok(hv) = HeaderValue::from_str(rid) {
        out.insert("x-ds41-request-id", hv);
    }
    out
}

/// The forwarded request: client headers minus static and `Connection:`-nominated hop headers.
/// When `swap_upstream_key` is true (non-su client key or distinct backend key), client auth
/// headers are stripped and replaced with `Authorization: Bearer <upstream_api_key>`.
#[allow(clippy::too_many_arguments)]
fn upstream_request(
    parts: &http::request::Parts,
    ctx: &RequestLogCtx,
    addr: &str,
    client_ip: IpAddr,
    upstream_api_key: Option<&str>,
    swap_upstream_key: bool,
    session: Option<&str>,
    body: Bytes,
) -> http::Result<Request<Full<Bytes>>> {
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or(ctx.path.as_str(), |pq| pq.as_str());
    let conn_hops = connection_hop_headers(&parts.headers);
    let mut req = Request::builder()
        .method(parts.method.clone())
        .uri(path_and_query)
        .header(header::HOST, addr);
    for (name, value) in &parts.headers {
        let lower = name.as_str();
        if swap_upstream_key && (lower == "authorization" || lower == "x-api-key") {
            continue;
        }
        if !is_hop_header(lower)
            && !conn_hops.contains(lower)
            && lower != "x-ds41-request-id"
            && lower != "x-session-key"
        {
            req = req.header(name, value);
        }
    }
    if swap_upstream_key {
        if let Some(hv) = bearer_header(upstream_api_key) {
            req = req.header(header::AUTHORIZATION, hv);
        }
    } else {
        let has_auth = req
            .headers_ref()
            .is_some_and(|h| h.contains_key(header::AUTHORIZATION) || h.contains_key("x-api-key"));
        if !has_auth {
            if let Some(hv) = loopback_bearer(client_ip, upstream_api_key) {
                req = req.header(header::AUTHORIZATION, hv);
            }
        }
    }
    if let Some(Ok(hv)) = session.map(HeaderValue::from_str) {
        req = req.header(SESSION_KEY_HEADER, hv);
    }
    if let Ok(hv) = HeaderValue::from_str(&ctx.rid) {
        req = req.header(REQUEST_ID_HEADER, hv);
    }
    if !body.is_empty() || parts.method == Method::POST {
        req = req.header(header::CONTENT_LENGTH, body.len());
    }
    req.body(Full::new(body))
}

/// Aborts the task on drop unless it was taken.
struct AbortOnDrop(Option<JoinHandle<()>>);

impl AbortOnDrop {
    fn take(&mut self) -> Option<JoinHandle<()>> {
        self.0.take()
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(task) = self.take() {
            task.abort();
        }
    }
}

type Upstream = (
    hyper::client::conn::http1::SendRequest<Full<Bytes>>,
    AbortOnDrop,
);

/// Dial and HTTP/1.1-handshake a backend. The error is `(router failure, sidecar 502 detail)`.
async fn connect_backend(backend: &BackendSpec) -> Result<Upstream, (String, String)> {
    if backend.scheme != "http" {
        let reason = format!("unsupported scheme: {}", backend.scheme);
        return Err((reason.clone(), reason));
    }
    let dial = TcpStream::connect(backend.addr());
    let connect_err = match tokio::time::timeout(Duration::from_secs_f64(CONNECT_S), dial).await {
        Ok(Ok(stream)) => {
            let _ = stream.set_nodelay(true);
            let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .map_err(|e| {
                    let chain = error_chain(&e);
                    (
                        format!("http handshake: {chain}"),
                        format!("handshake failed: {chain}"),
                    )
                })?;
            let task = tokio::spawn(async move {
                let _ = conn.await;
            });
            return Ok((sender, AbortOnDrop(Some(task))));
        }
        Ok(Err(e)) => format!("connect: {e}"),
        Err(_) => format!("connect: timed out after {CONNECT_S}s"),
    };
    let detail = format!("connect failed: {connect_err}");
    Err((connect_err, detail))
}

/// Resolves once `stream` is seen closed. The poller exits when the receiver is dropped.
fn spawn_client_gone_monitor(stream: Option<&Arc<TcpStream>>) -> Option<oneshot::Receiver<()>> {
    let s = stream?;
    let (mut tx, rx) = oneshot::channel();
    if peek_client_gone(s) {
        let _ = tx.send(());
        return Some(rx);
    }
    let s = Arc::clone(s);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tx.closed() => return,
                _ = tokio::time::sleep(Duration::from_millis(25)) => {}
            }
            if peek_client_gone(&s) {
                break;
            }
        }
        let _ = tx.send(());
    });
    Some(rx)
}

/// Resolve `fut`, or `None` if the client hangs up or an operator force-cancels first.
async fn unless_client_gone_or_cancel<F: std::future::Future>(
    stream: Option<&Arc<TcpStream>>,
    cancel_rx: &mut watch::Receiver<bool>,
    fut: F,
) -> Option<F::Output> {
    let Some(rx) = spawn_client_gone_monitor(stream) else {
        return tokio::select! {
            biased;
            res = fut => Some(res),
            _ = relay::wait_force_cancel(Some(cancel_rx)) => None,
        };
    };
    tokio::select! {
        biased;
        res = fut => Some(res),
        _ = rx => None,
        _ = relay::wait_force_cancel(Some(cancel_rx)) => None,
    }
}

fn client_disconnected(during: &'static str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::BrokenPipe, during)
}

/// What is fixed about one proxied request. Dropping it before `log` ran ends the feed row and
/// cancels energy attribution.
struct RequestLogCtx {
    router: Arc<Router>,
    feed: Arc<dyn FeedApi>,
    stats_store: Option<Arc<StatsStore>>,
    solver_completion: Option<SolverCompletionHook>,
    cache_anomaly: Arc<std::sync::Mutex<CacheAnomalyTracker>>,
    rid: String,
    method: Method,
    path: String,
    client: String,
    ua: String,
    ts_start: f64,
    t_req_start: f64,
    api_key_id: Option<String>,
    api_key_name: Option<String>,
    key_hash: Option<String>,
    anomaly_session_key: Option<String>,
    prompt_tail: Option<String>,
    meta: RequestMeta,
    inflight: BTreeMap<String, u64>,
    mode: String,
    n: u64,
    bytes_in: u64,
    logged: AtomicBool,
}

/// What changes while the request is routed.
struct Trail {
    t0: f64,
    held_ms: u64,
    moved_from: Option<String>,
    fetch: FetchNote,
}

/// Outcome of the peer KV-cache fetch for a moved key: the log's `fetch` and `fetch_ms`.
enum FetchNote {
    None,
    Cancelled,
    Imported { ms: f64 },
    Skipped { outcome: String, ms: f64 },
    Failed { stage: String, ms: f64 },
}

impl FetchNote {
    fn label(&self) -> String {
        match self {
            Self::None => "none".to_string(),
            Self::Cancelled => "cancelled".to_string(),
            Self::Imported { .. } => "imported".to_string(),
            Self::Skipped { outcome, .. } => outcome.clone(),
            Self::Failed { stage, .. } => format!("failed:{stage}"),
        }
    }

    fn ms(&self) -> Option<f64> {
        match self {
            Self::None | Self::Cancelled => None,
            Self::Imported { ms } | Self::Skipped { ms, .. } | Self::Failed { ms, .. } => Some(*ms),
        }
    }
}

/// Feed-row phases before the relay reports its own `RelayPhase`.
#[derive(Clone, Copy)]
enum FeedPhase {
    Routing,
    Queued,
    Switching,
}

impl FeedPhase {
    fn as_str(self) -> &'static str {
        match self {
            Self::Routing => "routing",
            Self::Queued => "queued",
            Self::Switching => "switching",
        }
    }
}

/// How one request ended; the log's `error`, `cut`, `client_gone`, `refused` and `reason` follow.
#[derive(Clone, Copy)]
enum FinishKind<'a> {
    /// Upstream headers arrived and the body was relayed.
    Relayed { end: RelayEnd, refused: bool },
    /// The router or upstream failed the request; the reason names a router-side rejection.
    HttpError(Option<&'a str>),
    /// A 400 body truncated before headers committed.
    Cut,
    /// A memory-refusal 400 relayed to the client.
    Refused,
    /// The client hung up before upstream headers.
    ClientGone,
    /// The router's own 503.
    Unavailable(Option<&'a str>),
}

impl<'a> FinishKind<'a> {
    fn is_error(self, status: Option<u16>) -> bool {
        match self {
            Self::Relayed { end, refused } => {
                refused || end == RelayEnd::UpstreamCut || status.is_some_and(|s| s >= 400)
            }
            _ => true,
        }
    }

    fn cut(self) -> bool {
        matches!(
            self,
            Self::Cut
                | Self::Relayed {
                    end: RelayEnd::UpstreamCut,
                    ..
                }
        )
    }

    fn client_gone(self) -> bool {
        match self {
            Self::ClientGone => true,
            Self::Unavailable(reason) => reason == Some("client_gone"),
            Self::Relayed { end, .. } => end.client_gone(),
            _ => false,
        }
    }

    fn refused(self) -> bool {
        matches!(self, Self::Refused | Self::Relayed { refused: true, .. })
    }

    fn reason(self) -> Option<&'a str> {
        match self {
            Self::HttpError(reason) | Self::Unavailable(reason) => reason,
            Self::ClientGone => Some("client_gone"),
            _ => None,
        }
    }
}

/// The log fields of one finished request. `group` is the backend that served it, if picked.
struct Finish<'a> {
    kind: FinishKind<'a>,
    status: Option<u16>,
    group: Option<&'a str>,
    ttfb_ms: Option<f64>,
    ttft_ms: Option<f64>,
    /// Defaults to the time since `Trail::t0`.
    dur_ms: Option<f64>,
    bytes_out: u64,
    usage: Option<&'a Value>,
    /// Supplies the model name when the request named none.
    response: Option<&'a UsageTail>,
}

impl<'a> Finish<'a> {
    fn new(kind: FinishKind<'a>, status: Option<u16>, group: Option<&'a str>) -> Self {
        Self {
            kind,
            status,
            group,
            ttfb_ms: None,
            ttft_ms: None,
            dur_ms: None,
            bytes_out: 0,
            usage: None,
            response: None,
        }
    }

    fn client_gone(group: &'a str) -> Self {
        Self::new(FinishKind::ClientGone, None, Some(group))
    }
}

fn build_solver_completion_report(
    method: &Method,
    ts_end: f64,
    end: &Finish<'_>,
    trail: &Trail,
    normalized: Option<(Option<u64>, Option<u64>, Option<u64>)>,
    prompt_tokens_incomplete: bool,
    model: Option<String>,
) -> Option<SolverCompletionReport> {
    if *method != Method::POST {
        return None;
    }
    let finish_ok = !end.kind.is_error(end.status)
        && !end.kind.refused()
        && end.status.is_some_and(|s| (200..300).contains(&s));
    let client_gone = end.kind.client_gone();
    if !finish_ok || client_gone || prompt_tokens_incomplete {
        return None;
    }
    let backend_name = end.group?.to_string();
    let ttft_ms = end.ttft_ms.filter(|t| t.is_finite() && *t >= 0.0)?;
    let (Some(prompt_tokens), Some(cached_tokens), _) = normalized? else {
        return None;
    };
    let uncached = prompt_tokens.checked_sub(cached_tokens)?;
    if uncached < crate::solver::model::MIN_TP0_UNCACHED_TOKENS {
        return None;
    }
    let fetch_ms = trail.fetch.ms().unwrap_or(0.0);
    if !fetch_ms.is_finite() || fetch_ms < 0.0 || ttft_ms < fetch_ms {
        return None;
    }
    Some(SolverCompletionReport {
        ts: ts_end,
        backend_name,
        model,
        prompt_tokens,
        cached_tokens,
        ttft_ms,
        fetch_ms,
        admission_hold_ms: trail.held_ms as f64,
    })
}

impl RequestLogCtx {
    fn update_feed(&self, patch: Value) {
        self.feed.rows().update(&self.rid, patch);
    }

    fn set_phase(&self, phase: FeedPhase) {
        self.update_feed(json!({"phase": phase.as_str()}));
    }

    /// Count the request against the router, then `log` it.
    fn finish(&self, trail: &Trail, mut end: Finish<'_>) {
        let dur_ms = *end
            .dur_ms
            .get_or_insert_with(|| (self.router.now() - trail.t0) * 1000.0);
        self.router.record(
            end.group,
            end.kind.is_error(end.status),
            end.ttfb_ms,
            Some(dur_ms),
            self.bytes_in,
            end.bytes_out,
            None,
        );
        self.log(trail, end);
    }

    /// Write the structured log entry to the feed, request log, and stats store.
    fn log(&self, trail: &Trail, end: Finish<'_>) {
        self.logged.store(true, Ordering::Relaxed);
        let ts_end = unix_now_s();
        let mut entry = json!({
            "id": self.rid,
            "method": self.method.as_str(),
            "client": self.client,
            "ua": self.ua,
            "ts_start": self.ts_start,
            "ts_end": ts_end,
            "ttfb_ms": end.ttfb_ms,
            "ttft_ms": end.ttft_ms,
            "dur_ms": end.dur_ms,
            "total_ms": (self.router.now() - self.t_req_start) * 1000.0,
            "status": end.status,
            "error": end.kind.is_error(end.status),
            "cut": end.kind.cut(),
            "client_gone": end.kind.client_gone(),
            "bytes_in": self.bytes_in,
            "bytes_out": end.bytes_out,
            "path": self.path,
            "key": self.key_hash,
            "api_key_id": self.api_key_id,
            "api_key_name": self.api_key_name,
            "group": end.group,
            "moved_from": trail.moved_from,
            "inflight": self.inflight,
            "fetch": trail.fetch.label(),
            "fetch_ms": trail.fetch.ms(),
            "mode": self.mode,
            "N": self.n,
            "held_ms": trail.held_ms,
        });
        if end.kind.refused() {
            entry["refused"] = true.into();
        }
        if let Some(reason) = end.kind.reason() {
            entry["reason"] = reason.into();
        }
        if end.usage.is_some() {
            let (prompt, cached, completion) = extract_usage_counts(end.usage);
            entry["prompt_tokens"] = json!(prompt);
            entry["cached_tokens"] = json!(cached);
            entry["completion_tokens"] = json!(completion);
        }
        entry["prompt_tail"] = json!(self.prompt_tail);

        let store = self.stats_store.as_deref();
        let active_wh = store.and_then(|st| st.finish_request_energy(&self.rid, ts_end));
        let mut meta = self.meta.clone();
        meta.model = meta
            .model
            .or_else(|| end.response.and_then(UsageTail::response_model));
        attach_request_meta(&mut entry, &meta, active_wh);
        let normalized = end
            .usage
            .map(|u| extract_normalized_usage_counts(&self.path, Some(u)));
        if let Some((Some(prompt), ..)) = normalized {
            if self.path == "/v1/messages" || entry["prompt_tokens"].as_u64() != Some(prompt) {
                entry["stats_prompt_tokens"] = prompt.into();
            }
        }
        let creation = end.usage.and_then(|u| u.get("cache_creation_input_tokens"));
        if let Some(creation) = creation.and_then(Value::as_u64) {
            entry["cache_creation_tokens"] = creation.into();
        }
        let prompt_incomplete = self.path == "/v1/messages"
            && entry
                .get("stats_prompt_tokens")
                .and_then(Value::as_u64)
                .is_none()
            && entry
                .get("cache_creation_tokens")
                .and_then(Value::as_u64)
                .is_none();
        let clean_2xx_post = self.method == Method::POST
            && GENERATION_PATHS.contains(&self.path.as_str())
            && !end.kind.is_error(end.status)
            && !end.kind.refused()
            && !end.kind.client_gone()
            && !prompt_incomplete
            && end.status.is_some_and(|s| (200..300).contains(&s));
        if clean_2xx_post {
            if let (Some(group), Some((Some(prompt_toks), Some(cached_toks), _)), Some(sess)) =
                (end.group, normalized, self.anomaly_session_key.as_deref())
            {
                if let Ok(mut tracker) = self.cache_anomaly.lock() {
                    tracker.record_completion(
                        self.ts_start,
                        ts_end,
                        group,
                        sess,
                        meta.model.as_deref(),
                        prompt_toks,
                        cached_toks,
                    );
                }
            }
        }
        if let Some(ref hook) = self.solver_completion {
            if let Some(report) = build_solver_completion_report(
                &self.method,
                ts_end,
                &end,
                trail,
                normalized,
                prompt_incomplete,
                meta.model.clone(),
            ) {
                hook(report);
            }
        }
        self.feed.rows().finish(&self.rid, entry.clone());
        if self.method != Method::POST {
            return;
        }
        self.feed.write_log(&entry);
        let Some(st) = store else {
            return;
        };
        if let Some(mut row) = crate::stats::row_from_log_entry(&entry, active_wh) {
            if let Some(counts) = normalized {
                (row.prompt_tokens, row.cached_tokens, row.completion_tokens) = counts;
            }
            st.record_request(row);
        }
    }

    /// Log and build the router's own 503.
    fn unavailable(
        &self,
        trail: &Trail,
        dur_ms: Option<f64>,
        error: &str,
        reason: Option<&str>,
        retry_after: Option<&'static str>,
    ) -> Response<ProxyBody> {
        let mut body = json!({"error": error});
        if let Some(reason) = reason {
            body["reason"] = reason.into();
        }
        let resp = json_reply(StatusCode::SERVICE_UNAVAILABLE, &body);
        self.finish(
            trail,
            Finish {
                dur_ms,
                bytes_out: body.to_string().len() as u64,
                ..Finish::new(FinishKind::Unavailable(reason), Some(503), None)
            },
        );
        match retry_after {
            Some(secs) => with_header(resp, header::RETRY_AFTER, secs),
            None => resp,
        }
    }

    /// Log and build a 400 the router answers itself.
    fn rejected(&self, trail: &Trail, reason: &str) -> Response<ProxyBody> {
        let body = json!({"error": reason});
        self.log(
            trail,
            Finish {
                dur_ms: Some((self.router.now() - self.t_req_start) * 1000.0),
                bytes_out: body.to_string().len() as u64,
                ..Finish::new(FinishKind::HttpError(Some(reason)), Some(400), None)
            },
        );
        json_reply(StatusCode::BAD_REQUEST, &body)
    }

    /// Log and build the 502/504 for a backend that was picked but failed.
    fn gateway_error(
        &self,
        trail: &Trail,
        backend: &str,
        status: StatusCode,
        error: String,
    ) -> Response<ProxyBody> {
        let body = json!({"error": error});
        let kind = FinishKind::HttpError(None);
        self.finish(
            trail,
            Finish {
                bytes_out: body.to_string().len() as u64,
                ..Finish::new(kind, Some(status.as_u16()), Some(backend))
            },
        );
        json_reply(status, &body)
    }

    /// Relay a fully buffered upstream 400, logging its usage.
    fn buffered_400(
        &self,
        trail: &Trail,
        backend: &str,
        headers: &HeaderMap,
        body: Bytes,
        refused: bool,
    ) -> Response<ProxyBody> {
        self.router.proxied(backend);
        self.router.status(backend, 400);
        let ttfb_ms = (self.router.now() - trail.t0) * 1000.0;
        let usage = extract_usage(&body, Some(false));
        let kind = if refused {
            FinishKind::Refused
        } else {
            FinishKind::HttpError(None)
        };
        self.finish(
            trail,
            Finish {
                ttfb_ms: Some(ttfb_ms),
                dur_ms: Some(ttfb_ms),
                bytes_out: body.len() as u64,
                usage: usage.as_ref(),
                ..Finish::new(kind, Some(400), Some(backend))
            },
        );
        build_buffered_response(StatusCode::BAD_REQUEST, headers, backend, body, false)
    }
}

impl Drop for RequestLogCtx {
    fn drop(&mut self) {
        if !self.logged.load(Ordering::Relaxed) {
            self.feed.rows().end(&self.rid);
            if let Some(st) = &self.stats_store {
                st.cancel_request(&self.rid);
            }
        }
    }
}

/// Records `client_gone` when the request ends before upstream headers, whether the peek monitor
/// saw EOF first or Hyper dropped this future.
struct PrefillCancelGuard<'a>(Option<(&'a RequestLogCtx, &'a Trail, &'a str)>);

impl PrefillCancelGuard<'_> {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for PrefillCancelGuard<'_> {
    fn drop(&mut self) {
        if let Some((ctx, trail, group)) = self.0 {
            ctx.finish(trail, Finish::client_gone(group));
        }
    }
}

/// Detaches this attempt's serving nodes from power attribution unless the response streams.
struct StatsNodesGuard<'a>(Option<(&'a StatsStore, &'a str)>);

impl StatsNodesGuard<'_> {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for StatsNodesGuard<'_> {
    fn drop(&mut self) {
        if let Some((store, rid)) = self.0 {
            store.discard_request_attempt(rid, unix_now_s());
        }
    }
}

struct KeyRequestGuard {
    cluster: Arc<dyn ClusterApi>,
    key: String,
}

impl Drop for KeyRequestGuard {
    fn drop(&mut self) {
        self.cluster.finish_key_request(&self.key);
    }
}

struct RouteClaimGuard {
    router: Arc<Router>,
    key: Option<String>,
    claim: Option<crate::router::RouteClaim>,
}

impl RouteClaimGuard {
    fn chain(&mut self, next: Option<crate::router::RouteClaim>) {
        self.claim = next.or(self.claim.take());
    }

    fn revert_now(&mut self) {
        self.router
            .revert_route_claim(self.key.as_deref(), self.claim.take());
    }

    fn disarm(&mut self) {
        self.claim = None;
    }
}

impl Drop for RouteClaimGuard {
    fn drop(&mut self) {
        self.revert_now();
    }
}

/// The holds of a primary-routed request. Field order is drop order: the branch goes before the
/// route claim (`AGENTS.md`), then the slot, the generation count and the key request.
struct PrimaryHolds {
    branch: Option<InflightBranchGuard>,
    route_claim: RouteClaimGuard,
    inflight: Option<InflightGuard>,
    generation: Option<GenerationGuard>,
    key_request: Option<KeyRequestGuard>,
    _normal_priority: Option<NormalPriorityGuard>,
}

impl PrimaryHolds {
    /// Give back a pick that cannot serve, before picking again.
    fn abandon_pick(&mut self) {
        self.branch = None;
        self.route_claim.revert_now();
        self.inflight = None;
    }
}

/// What a relayed response holds until it finishes.
enum AttemptTarget {
    Sidecar(SidecarInflightGuard),
    Primary(PrimaryHolds),
}

/// What a proxied request is, decided once before admission.
enum RequestKind {
    Other,
    /// A generation request for the primary engine other than chat completions.
    PrimaryGen,
    PrimaryChat,
    Sidecar {
        model: String,
    },
}

impl RequestKind {
    fn classify(is_post: bool, path: &str, sidecar_model: Option<String>) -> Self {
        match sidecar_model {
            Some(model) => Self::Sidecar { model },
            None if !is_post || !GENERATION_PATHS.contains(&path) => Self::Other,
            None if path == "/v1/chat/completions" => Self::PrimaryChat,
            None => Self::PrimaryGen,
        }
    }

    fn is_primary_generation(&self) -> bool {
        matches!(self, Self::PrimaryGen | Self::PrimaryChat)
    }

    fn is_primary_chat(&self) -> bool {
        matches!(self, Self::PrimaryChat)
    }
}

/// The one extra admission wait a request gets if its home is reserved before the first pick.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WaitState {
    Fresh,
    /// The first wait held and the home is still reserved: waiting again would double the budget.
    HeldStillReserved,
    Rewaited,
}

/// A moved key's cache is fetched at most once, after the first successful pick.
#[derive(Clone, Copy)]
enum FetchPhase {
    Pending,
    Done,
}

/// The home the key had at the first pick, which `moved_from` is measured against.
enum RetryOrigin {
    Unpicked,
    NoPrev,
    Prev(BackendSpec),
}

fn resolve_live_primary_model(state: &ProxyState) -> Option<String> {
    state
        .sampler
        .as_ref()
        .and_then(|s| s.primary_loaded_model())
        .or_else(|| {
            state
                .sidecar
                .as_ref()
                .and_then(|sc| sc.primary_model())
                .map(str::to_string)
        })
}

async fn yield_low_priority(
    state: &ProxyState,
    peek: Option<&Arc<TcpStream>>,
    force_cancel_rx: &mut watch::Receiver<bool>,
    pin_group: Option<&str>,
    trail: &mut Trail,
    low_yielded_ms: &mut u64,
    cancel_msg: &'static str,
) -> std::io::Result<()> {
    let remaining = state
        .priority_gate
        .yield_timeout
        .saturating_sub(Duration::from_millis(*low_yielded_ms));
    let should_yield = || {
        if state.priority_gate.queued_normal() > 0 {
            return true;
        }
        let mut barred = state.cluster.barred_backends(None, 0, 0, None);
        if let Some(sc) = state.sidecar.as_ref().filter(|sc| sc.enabled()) {
            barred.extend(sc.barred_for_primary());
        }
        barred.extend(state.cluster.sleeping_backends());
        !state.router.has_low_priority_headroom(&barred, pin_group)
    };
    let Some(ms) = unless_client_gone_or_cancel(
        peek,
        force_cancel_rx,
        state
            .priority_gate
            .yield_if_contended(remaining, state.router.slot_freed(), should_yield),
    )
    .await
    else {
        return Err(client_disconnected(cancel_msg));
    };
    *low_yielded_ms = low_yielded_ms.saturating_add(ms);
    trail.held_ms = trail.held_ms.saturating_add(ms);
    Ok(())
}

async fn wait_admission(
    state: &ProxyState,
    peek: Option<&Arc<TcpStream>>,
    home: Option<&str>,
    prompt_tokens: usize,
    uncached: usize,
    priority: RequestPriority,
) -> Result<u64, String> {
    let _queued = (priority > RequestPriority::Low).then(|| state.priority_gate.queue_normal());
    state
        .cluster
        .wait_admission_for(
            home,
            prompt_tokens,
            uncached,
            None,
            spawn_client_gone_monitor(peek),
            ADMISSION_MAX_WAIT,
        )
        .await
}

fn progress_patch(p: RelayProgress) -> Value {
    let mut patch = json!({
        "phase": p.phase.as_str(),
        "generated_tokens": p.generated_tokens,
        "bytes_out": p.bytes_out,
    });
    let optional = [
        ("ttft_ms", p.ttft_ms.map(|t| Value::from(round_dp(t, 1)))),
        ("decode_tps", p.decode_tps.map(Value::from)),
        ("prompt_tokens", p.prompt_tokens.map(Value::from)),
        ("cached_tokens", p.cached_tokens.map(Value::from)),
        ("model", p.model.map(Value::from)),
    ];
    for (name, value) in optional {
        if let Some(value) = value {
            patch[name] = value;
        }
    }
    patch
}

/// The `prompt_tail` and identity fields a POST adds to its in-flight feed row.
fn inflight_patch(ctx: &RequestLogCtx, decoded: Option<&Value>) -> Value {
    let mut patch = json!({"prompt_tail": ctx.prompt_tail});
    let without_session = RequestMeta {
        session_id: None,
        ..ctx.meta.clone()
    };
    attach_request_meta(&mut patch, &without_session, None);
    let max_tokens = decoded
        .and_then(|req| {
            ["max_tokens", "max_completion_tokens", "max_output_tokens"]
                .iter()
                .find_map(|k| req.get(*k))
        })
        .and_then(Value::as_u64)
        .filter(|&v| v > 0);
    if let Some(max_tokens) = max_tokens {
        patch["max_tokens"] = max_tokens.into();
    }
    if GENERATION_PATHS.contains(&ctx.path.as_str()) && ctx.bytes_in > 0 {
        patch["prompt_tokens_est"] = ctx.bytes_in.div_ceil(4).into();
    }
    patch
}

/// Core HTTP request handler invoked by `serve_listener`.
/// Returning `Err(...)` aborts the TCP connection before headers commit (used for truncated buffered 400).
pub async fn handle_request(
    req: Request<Incoming>,
    client_ip: IpAddr,
    state: Arc<ProxyState>,
) -> std::io::Result<Response<ProxyBody>> {
    handle_request_with_stream(req, client_ip, state, None).await
}

async fn handle_request_with_stream(
    req: Request<Incoming>,
    client_ip: IpAddr,
    state: Arc<ProxyState>,
    peek_stream: Option<Arc<TcpStream>>,
) -> std::io::Result<Response<ProxyBody>> {
    let method = req.method().clone();
    if method == Method::CONNECT {
        return Ok(method_not_allowed_reply(&["GET", "POST", "HEAD"]));
    }
    let path = req.uri().path().to_string();

    // /v1/cache* and /v1/internal* are never exposed. The router has no Prometheus /metrics, and a
    // local 404 keeps scrapers (e.g. mlxtop) out of Live & Recent Requests and error counters.
    if ["/v1/cache", "/v1/internal", "/metrics"]
        .iter()
        .any(|root| is_under(&path, root))
    {
        return Ok(not_found_reply());
    }
    if ["/display", "/layout", "/ingest"]
        .iter()
        .any(|root| is_under(&path, root))
    {
        return Ok(handle_display_route(req, &path, client_ip, &state).await);
    }
    if path == "/admin/keys" || path.starts_with("/admin/keys/") {
        return Ok(handle_admin_keys(req, &path, client_ip, &state).await);
    }
    if method == Method::GET {
        let query = req.uri().query().unwrap_or("").to_string();
        let local = handle_local_get(req.headers(), &path, &query, client_ip, &state).await;
        if let Some(resp) = local {
            return Ok(resp);
        }
    }
    if method == Method::POST && path == "/cluster/mode" {
        return Ok(handle_cluster_mode(req, client_ip, &state).await);
    }
    if method == Method::POST && path == "/cluster/lease" {
        return Ok(handle_cluster_lease(req, client_ip, &state).await);
    }
    if method == Method::POST && path == "/cluster/sleep" {
        return Ok(handle_cluster_sleep(req, client_ip, &state).await);
    }
    if method == Method::POST && path == "/requests/cancel" {
        return Ok(handle_request_cancel(req, client_ip, &state).await);
    }
    if let Some(allowed) = route_allowed_methods(&path) {
        if !allowed.iter().any(|&m| m == method.as_str()) {
            return Ok(method_not_allowed_reply(allowed));
        }
    }
    proxy_request(req, path, client_ip, state, peek_stream).await
}

async fn proxy_request(
    req: Request<Incoming>,
    path: String,
    client_ip: IpAddr,
    state: Arc<ProxyState>,
    peek_stream: Option<Arc<TcpStream>>,
) -> std::io::Result<Response<ProxyBody>> {
    // Enforce proxy inference auth BEFORE reading request bodies, waking idle nodes, or picking
    // a backend (closes the loopback S1 bypass for unauthenticated remote callers).
    let principal = state.authenticate(client_ip, req.headers());
    if principal.is_denied() {
        return Ok(unauthorized());
    }
    if !principal.can_inference() {
        return Ok(forbidden("inference privilege required"));
    }
    let client_id = principal.client_identity().cloned();
    let swap_upstream_key = client_id.is_some() || state.backend_api_key.is_some();
    let upstream_key = state.upstream_api_key();

    let method = req.method().clone();
    let peek = peek_stream.as_ref();
    // Capture entry timestamps before reading the body so total_ms includes upload time.
    let ts_start = unix_now_s();
    let t_req_start = state.router.now();

    let (parts, incoming) = req.into_parts();
    let read = read_request_body(&method, &parts.headers, incoming, state.read_timeout).await;
    let mut body_bytes = match read {
        Ok(bytes) => bytes,
        Err((status, msg)) => return Ok(closing(error_reply(status, msg))),
    };
    let received_len = body_bytes.len() as u64;
    let is_post = method == Method::POST;

    let (key, messages, mut decoded_req) = if is_post {
        parse_request(&body_bytes)
    } else {
        (None, None, None)
    };
    let wants_live = decoded_req
        .as_ref()
        .and_then(|v| v.get("model"))
        .and_then(Value::as_str)
        .is_some_and(|m| m.trim().eq_ignore_ascii_case("live"));
    if wants_live {
        if let Some(resolved) = resolve_live_primary_model(&state) {
            if let Some(rewritten) = rewrite_top_level_model(&body_bytes, &resolved) {
                body_bytes = Bytes::from(rewritten);
                if let Some(obj) = decoded_req.as_mut().and_then(Value::as_object_mut) {
                    obj.insert("model".into(), Value::String(resolved));
                }
            }
        }
    }
    if let Some(ref client) = client_id {
        if is_post && !client.rights.models.is_empty() {
            let req_model = decoded_req
                .as_ref()
                .and_then(|v| v.get("model"))
                .and_then(Value::as_str);
            if !client.rights.allows_model(req_model) {
                return Ok(forbidden("model not permitted for this API key"));
            }
        }
    }
    let pin_group = parts
        .headers
        .get(PIN_GROUP_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    // Answered locally, so it never opens a feed row.
    if method == Method::GET && path == "/v1/models" && pin_group.is_none() {
        if let Some(sc) = state.sidecar.as_ref().filter(|sc| sc.enabled()) {
            let upstream_auth_owned = if swap_upstream_key {
                upstream_key.map(|k| format!("Bearer {k}"))
            } else {
                parts
                    .headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .map(String::from)
            };
            if let Some(merged) = sc.merged_models_json(upstream_auth_owned.as_deref()).await {
                let out = match client_id.as_ref() {
                    Some(c) => filter_models_json(merged, &c.rights),
                    None => merged,
                };
                return Ok(json_reply(StatusCode::OK, &out));
            }
        }
    }

    let key_hash = key
        .as_deref()
        .map(|k| hex::encode(&Sha256::digest(k.as_bytes())[..8]));
    let anomaly_session_key =
        cache_anomaly::anomaly_session_key(&parts.headers, decoded_req.as_ref(), key_hash.as_deref());
    let (mode, n) = state.cluster.layout_mode_n();
    let ctx = RequestLogCtx {
        router: Arc::clone(&state.router),
        feed: Arc::clone(&state.feed),
        stats_store: state.stats_store.clone(),
        solver_completion: state.solver_completion.clone(),
        cache_anomaly: Arc::clone(&state.cache_anomaly),
        rid: next_request_id(),
        method: method.clone(),
        path,
        client: client_ip.to_string(),
        ua: parts
            .headers
            .get(header::USER_AGENT)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .chars()
            .take(64)
            .collect(),
        ts_start,
        t_req_start,
        api_key_id: client_id.as_ref().map(|c| c.id.clone()),
        api_key_name: client_id.as_ref().map(|c| c.name.clone()),
        meta: extract_request_meta(&parts.headers, decoded_req.as_ref(), key_hash.as_deref()),
        key_hash,
        anomaly_session_key,
        prompt_tail: decoded_req
            .as_ref()
            .filter(|_| is_post)
            .and_then(|r| prompt_tail(r, state.prompt_tail_chars)),
        inflight: state.router.inflight_snapshot(),
        mode,
        n,
        bytes_in: body_bytes.len() as u64,
        logged: AtomicBool::new(false),
    };
    ctx.feed.rows().begin(
        &ctx.rid,
        json!({
            "id": ctx.rid,
            "ts_start": ts_start,
            "method": method.as_str(),
            "path": ctx.path,
            "phase": FeedPhase::Routing.as_str(),
            "bytes_in": received_len,
            "group": null,
            "key": ctx.key_hash,
            "api_key_id": ctx.api_key_id,
            "api_key_name": ctx.api_key_name,
            "client": ctx.client,
            "ua": ctx.ua,
        }),
    );
    let mut force_cancel_rx = ctx.feed.rows().register_cancel(&ctx.rid);
    if is_post {
        ctx.update_feed(inflight_patch(&ctx, decoded_req.as_ref()));
    }
    let mut trail = Trail {
        t0: t_req_start,
        held_ms: 0,
        moved_from: None,
        fetch: FetchNote::None,
    };

    if pin_group
        .as_deref()
        .is_some_and(|pg| !state.router.has_backend(pg))
    {
        return Ok(ctx.rejected(&trail, "unknown pinned group"));
    }

    let sidecar_model = ctx.meta.model.clone().filter(|m| {
        is_post
            && state
                .sidecar
                .as_ref()
                .is_some_and(|sc| sc.is_sidecar_model(m))
    });
    let kind = RequestKind::classify(is_post, &ctx.path, sidecar_model);
    if kind.is_primary_generation() || matches!(kind, RequestKind::Sidecar { .. }) {
        // Principal is already authenticated & inference-authorized above.
        state.cluster.wake_for_request(pin_group.as_deref());
    }
    let prompt_tokens = if kind.is_primary_generation() {
        body_bytes.len().div_ceil(4)
    } else {
        0
    };
    let variant = if kind.is_primary_chat() {
        chat_cache_variant(&body_bytes)
    } else {
        Default::default()
    };

    // Hashed once per request: every branch lookup, claim, fetch and commit below reuses it.
    let chain = messages
        .as_deref()
        .filter(|_| kind.is_primary_chat() && key.is_some())
        .map(|msgs| message_chain(msgs, Some(&variant)));

    let home = pin_group
        .clone()
        .or_else(|| key.as_deref().and_then(|k| state.router.sticky_home(k)));
    let uncached_on_home = |k: &str, sid: &str| {
        state.router.uncached_for_home(
            state.cluster.as_ref(),
            home.as_deref(),
            k,
            sid,
            prompt_tokens,
        )
    };
    // Judged live on every pick (before admission AND under the held route slot):
    // re-peeks the current committed branch so concurrent advances cannot authorize stale credit.
    let uncached_now = || match (kind.is_primary_chat(), key.as_deref(), chain.as_deref()) {
        (true, Some(k), Some(chain)) => match state.router.peek_chain(k, chain) {
            Some(live_sid) => uncached_on_home(k, &live_sid),
            None => prompt_tokens,
        },
        (true, Some(k), None) => uncached_on_home(k, k),
        _ => prompt_tokens,
    };

    let priority = ctx.meta.priority;
    let normal_priority_guard = if kind.is_primary_generation() && priority > RequestPriority::Low {
        Some(state.priority_gate.enter_normal())
    } else {
        None
    };

    let mut low_yielded_ms: u64 = 0;

    // Wait for cluster admission if switching is active (Primary DS4.1 only).
    let mut wait_state = WaitState::Fresh;
    if kind.is_primary_generation() {
        ctx.set_phase(FeedPhase::Queued);
        if priority == RequestPriority::Low {
            yield_low_priority(
                &state,
                peek,
                &mut force_cancel_rx,
                pin_group.as_deref(),
                &mut trail,
                &mut low_yielded_ms,
                "low-priority request cancelled while yielding to normal traffic",
            )
            .await?;
        }
        let t_wait = state.router.now();
        let uncached = uncached_now();
        // Pass None for stream because wait_admission already monitors client disconnects.
        let wait_res = unless_client_gone_or_cancel(
            None,
            &mut force_cancel_rx,
            wait_admission(&state, peek, home.as_deref(), prompt_tokens, uncached, priority),
        )
        .await;
        let Some(wait_res) = wait_res else {
            return Err(client_disconnected("request force-closed while queued"));
        };
        match wait_res {
            Ok(ms) => {
                trail.held_ms = trail.held_ms.saturating_add(ms);
                let still_reserved = ms > 0
                    && home
                        .as_deref()
                        .is_some_and(|h| state.cluster.is_home_reserved(h));
                if still_reserved {
                    wait_state = WaitState::HeldStillReserved;
                }
            }
            Err(reason) => {
                let dur_ms = (state.router.now() - t_wait) * 1000.0;
                trail.held_ms = trail
                    .held_ms
                    .saturating_add(dur_ms.max(0.0).round() as u64);
                return Ok(ctx.unavailable(
                    &trail,
                    Some(dur_ms),
                    "no backend reachable",
                    Some(&reason),
                    Some("1"),
                ));
            }
        }
        if priority == RequestPriority::Low {
            yield_low_priority(
                &state,
                peek,
                &mut force_cancel_rx,
                pin_group.as_deref(),
                &mut trail,
                &mut low_yielded_ms,
                "low-priority request cancelled while yielding after admission",
            )
            .await?;
        }
        if let Some(sc) = state.sidecar.as_ref().filter(|sc| sc.enabled()) {
            let _ = sc
                .ensure_primary_available(&state.router, pin_group.as_deref())
                .await;
        }
    }

    trail.t0 = state.router.now();
    let mut skip: HashSet<String> = HashSet::new();
    let mut origin = RetryOrigin::Unpicked;
    let mut holds = PrimaryHolds {
        branch: None,
        route_claim: RouteClaimGuard {
            router: Arc::clone(&state.router),
            key: key.clone(),
            claim: None,
        },
        inflight: None,
        generation: kind
            .is_primary_generation()
            .then(|| state.router.generation_guard()),
        key_request: None,
        _normal_priority: normal_priority_guard,
    };
    let mut last_refusal: Option<(BackendSpec, HeaderMap, Bytes)> = None;
    let mut allow_spill = true;
    let mut last_failed_spill_dst: Option<String> = None;
    let mut fetch_phase = if kind.is_primary_chat() {
        FetchPhase::Pending
    } else {
        FetchPhase::Done
    };
    let mut recovery_zero_retries: usize = 0;
    let mut recovery_attempts: usize = 0;

    loop {
        let (backend, sidecar_guard, prev, is_spill) = if let RequestKind::Sidecar { model } = &kind {
            let sc = state.sidecar.as_ref().expect("sidecar present");
            ctx.set_phase(FeedPhase::Switching);
            let acquired = sc
                .acquire_for_sidecar(
                    &state.router,
                    state.cluster.as_ref(),
                    model,
                    key.as_deref(),
                    pin_group.as_deref(),
                )
                .await;
            match acquired {
                Ok((spec, guard)) => (spec, Some(guard), None, false),
                Err(reason) => {
                    return Ok(ctx.unavailable(
                        &trail,
                        None,
                        "sidecar unavailable",
                        Some(&reason),
                        Some("2"),
                    ));
                }
            }
        } else {
            if kind.is_primary_generation()
                && skip.is_empty()
                && wait_state == WaitState::Fresh
                && home
                    .as_deref()
                    .is_some_and(|h| state.cluster.is_home_reserved(h))
            {
                wait_state = WaitState::Rewaited;
                holds.generation = None;
                let t_rewait = state.router.now();
                let uncached = uncached_now();
                let wait_res = unless_client_gone_or_cancel(
                    None,
                    &mut force_cancel_rx,
                    wait_admission(&state, peek, home.as_deref(), prompt_tokens, uncached, priority),
                )
                .await;
                let Some(wait_res) = wait_res else {
                    return Err(client_disconnected("request force-closed while queued"));
                };
                match wait_res {
                    Ok(ms) => {
                        trail.held_ms = trail.held_ms.saturating_add(ms);
                        if priority == RequestPriority::Low {
                            yield_low_priority(
                                &state,
                                peek,
                                &mut force_cancel_rx,
                                pin_group.as_deref(),
                                &mut trail,
                                &mut low_yielded_ms,
                                "low-priority request cancelled while yielding after home rewait",
                            )
                            .await?;
                        }
                        trail.t0 = state.router.now();
                        continue;
                    }
                    Err(reason) => {
                        let wait_ms = (state.router.now() - t_rewait) * 1000.0;
                        trail.held_ms = trail
                            .held_ms
                            .saturating_add(wait_ms.max(0.0).round() as u64);
                        return Ok(ctx.unavailable(
                            &trail,
                            Some(wait_ms),
                            "no backend reachable",
                            Some(&reason),
                            Some("1"),
                        ));
                    }
                }
            }
            if holds.key_request.is_none() {
                if let Some(k) = &key {
                    state.cluster.begin_key_request(k, kind.is_primary_chat());
                    holds.key_request = Some(KeyRequestGuard {
                        cluster: Arc::clone(&state.cluster),
                        key: k.clone(),
                    });
                }
            }
            if kind.is_primary_generation() && holds.generation.is_none() {
                holds.generation = Some(state.router.generation_guard());
            }
            let strict_live = last_refusal.is_some();
            // Cap and credit are read together, before the pick, under the slot, and again once
            // the branch SID is claimed so a concurrent ancestor claim cannot authorize stale
            // credit.
            let barred = || {
                let mut out = if kind.is_primary_generation() {
                    let uncached = uncached_now();
                    state
                        .cluster
                        .barred_backends(home.as_deref(), prompt_tokens, uncached, None)
                } else {
                    Vec::new()
                };
                if let Some(sc) = state.sidecar.as_ref().filter(|sc| sc.enabled()) {
                    for name in sc.barred_for_primary() {
                        if !out.contains(&name) {
                            out.push(name);
                        }
                    }
                }
                for name in state.cluster.sleeping_backends() {
                    if !out.contains(&name) { out.push(name); }
                }
                out
            };
            let home_skipped = home.as_deref().is_some_and(|h| skip.contains(h));
            let pick_uncached = if home_skipped { prompt_tokens } else { uncached_now() };
            let prefill_hint =
                if kind.is_primary_generation() && pick_uncached >= LONG_PREFILL_TOKENS {
                    PrefillHint::LongPrefill
                } else {
                    PrefillHint::ShortOrDecode
                };
            let cold_home = kind.is_primary_chat()
                && pin_group.is_none()
                && home.is_some()
                && !home_skipped
                && key.as_deref().is_some_and(|k| {
                    state.router.is_cold_on_home(
                        k,
                        chain.as_deref(),
                        prompt_tokens,
                        pick_uncached,
                    )
                });
            let (chosen, prev, next_claim, is_spill) =
                state.router.pick_route_for_request_with_options(
                    key.as_deref(),
                    &skip,
                    strict_live,
                    pin_group.as_deref(),
                    state.cluster.as_ref(),
                    &barred,
                    kind.is_primary_chat(),
                    prefill_hint,
                    allow_spill,
                    cold_home,
                );
            if cold_home
                && !is_spill
                && prev
                    .as_ref()
                    .zip(chosen.as_ref())
                    .is_some_and(|(src, dst)| src.name != dst.name)
            {
                fetch_phase = FetchPhase::Done;
            }
            holds.route_claim.chain(next_claim);
            if matches!(origin, RetryOrigin::Unpicked) {
                origin = prev.clone().map_or(RetryOrigin::NoPrev, RetryOrigin::Prev);
            }
            if trail.moved_from.is_none() {
                if let (RetryOrigin::Prev(from), Some(to)) = (&origin, &chosen) {
                    trail.moved_from = (from.name != to.name).then(|| from.name.clone());
                }
            }

            let Some(backend) = chosen else {
                if let Some((refuser, headers, body)) = last_refusal {
                    holds.route_claim.revert_now();
                    trail.moved_from = None;
                    return Ok(ctx.buffered_400(&trail, &refuser.name, &headers, body, true));
                }

                let mut failure_reason: Option<String> = None;
                if kind.is_primary_generation()
                    && pin_group.is_none()
                    && skip.is_empty()
                    && state.cluster.should_hold_recovery()
                {
                    holds.key_request = None;
                    holds.generation = None;
                    let cancel_rx = spawn_client_gone_monitor(peek);
                    match state.cluster.wait_recovery(cancel_rx).await {
                        Ok(ms) => {
                            trail.held_ms = trail.held_ms.saturating_add(ms);
                            recovery_attempts += 1;
                            recovery_zero_retries = if ms == 0 {
                                recovery_zero_retries + 1
                            } else {
                                0
                            };
                            if recovery_zero_retries <= 2 && recovery_attempts <= 3 {
                                if priority == RequestPriority::Low {
                                    yield_low_priority(
                                        &state,
                                        peek,
                                        &mut force_cancel_rx,
                                        pin_group.as_deref(),
                                        &mut trail,
                                        &mut low_yielded_ms,
                                        "low-priority request cancelled while yielding after recovery",
                                    )
                                    .await?;
                                }
                                trail.t0 = state.router.now();
                                continue;
                            }
                        }
                        Err(reason) if reason == "no_recovery" => {}
                        Err(reason) => failure_reason = Some(reason),
                    }
                }
                return Ok(ctx.unavailable(
                    &trail,
                    None,
                    "no backend reachable",
                    failure_reason.as_deref(),
                    kind.is_primary_generation().then_some("1"),
                ));
            };

            holds.inflight = Some(state.router.wrap_acquired_inflight_with_phase(
                &backend.name,
                prefill_hint == PrefillHint::LongPrefill,
            ));
            (backend, None, prev, is_spill)
        };

        // After admission and route pick, resolve/allocate the branch ID and hold an RAII
        // in-flight branch guard that releases automatically on retry, refusal, error, or EOF.
        let session_id: Option<String> = match key.as_deref().filter(|_| kind.is_primary_chat()) {
            Some(k) => {
                let (sid, guard) = match chain.as_deref() {
                    Some(chain) => state
                        .router
                        .claim_chain_for_backend(k, chain, &backend.name),
                    None => {
                        let guard = state.router.acquire_inflight_branch(k, k, &backend.name);
                        (k.to_string(), guard)
                    }
                };
                holds.branch = Some(guard);
                Some(sid)
            }
            None => None,
        };
        // Re-check prompt cap against the actual claimed SID under both the held route slot and
        // branch guard so a concurrent branch claiming the ancestor cannot authorize stale credit.
        if let (Some(k), Some(sid)) = (key.as_deref(), session_id.as_deref()) {
            let uncached = uncached_on_home(k, sid);
            if state
                .cluster
                .barred_backends(home.as_deref(), prompt_tokens, uncached, None)
                .contains(&backend.name)
            {
                holds.abandon_pick();
                skip.insert(backend.name.clone());
                continue;
            }
            if kind.is_primary_generation() && uncached >= LONG_PREFILL_TOKENS {
                if let Some(ref guard) = holds.inflight {
                    guard.promote_to_long_prefill();
                }
            }
        }

        // Peer KV-cache fetch when moving sticky key off a previous backend.
        let mut cache_landed = false;
        let mut should_cool_spill = false;
        let mut fetch_outcome: Option<String> = None;
        if let (FetchPhase::Pending, Some(k), Some(src)) = (fetch_phase, key.as_deref(), &prev) {
            let same_failed_dst =
                last_failed_spill_dst.as_deref() == Some(backend.name.as_str());
            if src.name != backend.name && !same_failed_dst && state.cluster.fetch_enabled() {
                trail.fetch = FetchNote::None;
                let sid = state.router.fetch_sid_for_chain(
                    k,
                    session_id.as_deref(),
                    chain.as_deref(),
                    Some(&src.name),
                );
                let credit = state.router.prompt_credit(k, &sid, &src.box_name);
                let auth_hdrs = build_fetch_auth_headers(
                    &parts.headers,
                    &ctx.rid,
                    client_ip,
                    upstream_key,
                    swap_upstream_key,
                );
                let fetch = state.cluster.peer_fetch(k, &sid, src, &backend, &auth_hdrs);
                let Some(fetched) = unless_client_gone_or_cancel(peek, &mut force_cancel_rx, fetch).await else {
                    trail.fetch = FetchNote::Cancelled;
                    ctx.finish(&trail, Finish::client_gone(&backend.name));
                    return Err(client_disconnected("client disconnected during peer fetch"));
                };
                if let Some(res) = fetched {
                    let ms = res.total_ms;
                    let verdict = crate::cluster::mover::MoveVerdict::of(&res);
                    cache_landed = verdict == crate::cluster::mover::MoveVerdict::Flip;
                    // Only cool down `(key, src)` when the source itself cannot export the
                    // session; transient/skipped/dst-capacity refusals must not suppress spills
                    // to other healthy backends.
                    should_cool_spill = !cache_landed
                        && !res.memory_refused
                        && (verdict == crate::cluster::mover::MoveVerdict::Unmovable
                            || matches!(
                                res.outcome.as_str(),
                                "cache_miss" | "offer_404" | "export_404"
                            ));
                    fetch_outcome = Some(res.outcome.clone());
                    trail.fetch = if cache_landed {
                        if let Some(cr) = credit {
                            state.router.remember_imported_prompt(
                                k,
                                &sid,
                                &src.box_name,
                                &backend.box_name,
                                cr,
                            );
                        }
                        FetchNote::Imported { ms }
                    } else if res.outcome.starts_with("skipped:") {
                        FetchNote::Skipped {
                            outcome: res.outcome,
                            ms,
                        }
                    } else {
                        let stage = res.stage.unwrap_or_else(|| "fetch".to_string());
                        FetchNote::Failed { stage, ms }
                    };
                }
            }
        }
        // Never send a voluntary spill cold when peer KV transfer did not land on `backend`:
        // release the speculative `dst` slot (keeping `table[k]` untouched on warm `src`) and
        // re-pick with spilling disabled.
        if is_spill && !cache_landed {
            if let (Some(k), Some(src)) = (key.as_deref(), prev.as_ref()) {
                if should_cool_spill {
                    state.router.note_spill_failed(k, &src.name);
                }
                crate::util::emit_structured_log(&json!({
                    "ts": unix_now_s(),
                    "event": "route_spill_abort",
                    "rid": ctx.rid,
                    "key": ctx.key_hash,
                    "src": src.name,
                    "dst": backend.name,
                    "fetch": trail.fetch.label(),
                    "fetch_ms": trail.fetch.ms(),
                    "outcome": fetch_outcome,
                }));
            }
            last_failed_spill_dst = Some(backend.name.clone());
            holds.abandon_pick();
            trail.moved_from = None;
            origin = RetryOrigin::Unpicked;
            allow_spill = false;
            continue;
        }
        if is_spill && cache_landed {
            if let Some(k) = key.as_deref() {
                let claim =
                    state
                        .router
                        .commit_spill_claim(k, &backend.name, kind.is_primary_chat());
                holds.route_claim.chain(Some(claim));
            }
        }
        let route_moved = prev.as_ref().is_some_and(|src| src.name != backend.name);
        if !route_moved {
            trail.fetch = FetchNote::None;
        }
        if let Some(src) = prev.as_ref().filter(|src| src.name != backend.name) {
            let (live_mode, live_n) = state.cluster.layout_mode_n();
            let snapshot = state.router.route_debug_snapshot(state.cluster.as_ref());
            crate::util::emit_structured_log(&json!({
                "ts": unix_now_s(),
                "event": "route_move",
                "rid": ctx.rid,
                "key": ctx.key_hash,
                "src": src.name,
                "dst": backend.name,
                "fetch": trail.fetch.label(),
                "fetch_ms": trail.fetch.ms(),
                "held_ms": trail.held_ms,
                "mode": live_mode,
                "N": live_n,
                "src_admits": state.cluster.admits(&src.name),
                "src_reserved": state.cluster.is_home_reserved(&src.name),
                "snapshot": snapshot,
            }));
        }
        fetch_phase = FetchPhase::Done;

        let (mut sender, mut upstream_conn) = match connect_backend(&backend).await {
            Ok(upstream) => upstream,
            Err((failure, detail)) => {
                if sidecar_guard.is_some() {
                    let error = format!("sidecar {} {detail}", backend.name);
                    let status = StatusCode::BAD_GATEWAY;
                    return Ok(ctx.gateway_error(&trail, &backend.name, status, error));
                }
                state.router.failed(&backend.name, failure);
                skip.insert(backend.name.clone());
                holds.abandon_pick();
                continue;
            }
        };

        let built = upstream_request(
            &parts,
            &ctx,
            &backend.addr(),
            client_ip,
            upstream_key,
            swap_upstream_key,
            session_id.as_deref(),
            body_bytes.clone(),
        );
        let Ok(out_req) = built else {
            return Ok(closing(ctx.rejected(&trail, "invalid request")));
        };
        ctx.update_feed(json!({"group": backend.name, "phase": RelayPhase::Prefilling.as_str()}));

        // Upstream request sent; durable checkpoint + demand commit happens in on_finish on 2xx.
        // Attach serving nodes for power attribution ONLY after branch-cap, connect, and HTTP
        // handshake have succeeded; RAII guard detaches automatically if this attempt retries.
        let stats_nodes = StatsNodesGuard(state.stats_store.as_deref().map(|st| {
            let mut nodes = state.cluster.serving_nodes(&backend.name);
            if nodes.is_empty() && !backend.box_name.is_empty() {
                nodes.push(backend.box_name.clone());
            }
            st.attach_request_nodes(&ctx.rid, nodes, unix_now_s());
            (st, ctx.rid.as_str())
        }));
        let prefill_cancel = PrefillCancelGuard(Some((&ctx, &trail, &backend.name)));

        // Wait for upstream response headers with read_timeout, cancelling immediately if client
        // disconnects.
        let send = tokio::time::timeout(state.read_timeout, sender.send_request(out_req));
        let Some(resp_res) = unless_client_gone_or_cancel(peek, &mut force_cancel_rx, send).await else {
            drop(sender);
            drop(prefill_cancel);
            return Err(client_disconnected(
                "client disconnected before upstream headers",
            ));
        };
        prefill_cancel.disarm();

        let failure = match resp_res {
            Ok(Ok(r)) => Ok(r),
            Err(_) => Err((
                StatusCode::GATEWAY_TIMEOUT,
                format!("group {}: read timeout", backend.name),
            )),
            // Upstream IO/HTTP error after request sent: never replay.
            Ok(Err(e)) => Err((
                StatusCode::BAD_GATEWAY,
                format!("group {}: {e}", backend.name),
            )),
        };
        let upstream_resp = match failure {
            Ok(r) => r,
            Err((status, msg)) => {
                state.router.status(&backend.name, status.as_u16());
                return Ok(ctx.gateway_error(&trail, &backend.name, status, msg));
            }
        };

        let status = upstream_resp.status();
        let (up_parts, up_body) = upstream_resp.into_parts();

        // Special handling for 400 (non-HEAD): buffer completely to check memory refusal vs
        // truncated 400.
        if status == StatusCode::BAD_REQUEST && method != Method::HEAD {
            let buffered = tokio::select! {
                biased;
                res = read_buffered_400(up_parts.headers, up_body, state.read_timeout) => Some(res),
                _ = relay::wait_force_cancel(Some(&mut force_cancel_rx)) => None,
            };
            let Some(buffered) = buffered else {
                ctx.finish(&trail, Finish::client_gone(&backend.name));
                return Err(client_disconnected("request force-closed during 400 body"));
            };
            match buffered {
                Buffered400::Truncated => {
                    state.router.proxied(&backend.name);
                    state.router.status(&backend.name, 400);
                    state.router.cut(&backend.name);
                    let cut = Finish::new(FinishKind::Cut, None, Some(&backend.name));
                    ctx.finish(&trail, cut);
                    // Return Err BEFORE headers commit so hyper aborts the TCP socket immediately.
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "upstream 400 body truncated before headers committed",
                    ));
                }
                Buffered400::Complete { headers, body } => {
                    let refused = is_memory_refusal(&body, false);
                    // A sidecar acquire ignores `skip`, so retrying would pick it again forever.
                    if refused && sidecar_guard.is_none() {
                        state.router.refused(&backend.name);
                        skip.insert(backend.name.clone());
                        last_refusal = Some((backend, headers, body));
                        holds.abandon_pick();
                        continue;
                    }
                    return Ok(ctx.buffered_400(&trail, &backend.name, &headers, body, refused));
                }
            }
        }

        // All other status codes: stream through RelayBody!
        state.router.proxied(&backend.name);
        state.router.status(&backend.name, status.as_u16());
        stats_nodes.disarm();

        let feed_progress = Arc::clone(&ctx.feed);
        let rid_progress = ctx.rid.clone();
        let phase_handle = holds.inflight.as_ref().map(InflightGuard::phase_handle);
        let on_progress = Box::new(move |p: RelayProgress| {
            if p.phase == RelayPhase::Generating {
                if let Some(ref ph) = phase_handle {
                    ph.mark_decoding();
                }
            }
            feed_progress
                .rows()
                .update(&rid_progress, progress_patch(p));
        });

        // Ownership of ctx and the attempt's holds moves into the streaming finalizer.
        let mut target = match sidecar_guard {
            Some(guard) => AttemptTarget::Sidecar(guard),
            None => AttemptTarget::Primary(holds),
        };
        let cluster = Arc::clone(&state.cluster);
        let served = backend.clone();
        let t0 = trail.t0;
        let status_u16 = status.as_u16();
        let on_finish = Box::new(move |outcome: RelayOutcome| {
            let router = &ctx.router;
            let usage = outcome.tail.usage();
            let ok = (200..300).contains(&status_u16);
            let stream_refused = ok && outcome.tail.is_stream() && outcome.tail.has_refusal();
            // Commit on clean completion or when an SSE client disconnects after receiving the
            // terminal event (`[DONE]`, `message_stop`, `response.completed`). Zero-byte and
            // mid-stream disconnects remain uncommitted without penalizing the backend.
            let completed = ok
                && (outcome.end == RelayEnd::Complete
                    || (outcome.end == RelayEnd::ClientGone
                        && outcome.tail.is_stream()
                        && outcome.tail.saw_terminal()));
            match &mut target {
                AttemptTarget::Sidecar(guard) => {
                    if completed && !stream_refused {
                        guard.mark_succeeded();
                    }
                }
                AttemptTarget::Primary(holds) if stream_refused => {
                    router.refused(&served.name);
                    let drained = router.collect_drained_from(cluster.as_ref());
                    if router
                        .rehome_after_refusal(key.as_deref(), &served.name, &drained)
                        .is_some()
                    {
                        holds.route_claim.disarm();
                    }
                }
                AttemptTarget::Primary(holds) => {
                    let mut committed_sid = session_id.clone();
                    if completed {
                        if let Some(k) = &key {
                            router.clear_refusals(Some(k));
                            if kind.is_primary_chat() {
                                if let Some(chain) = chain {
                                    let cand = session_id.as_deref().unwrap_or(k);
                                    committed_sid = Some(router.commit_chain(
                                        k,
                                        cand,
                                        chain,
                                        &served.name,
                                    ));
                                } else if let Some(sid) = &session_id {
                                    router.commit_non_msg_chat_tag(k, sid, &served.name);
                                }
                                if let Some(sid) = &committed_sid {
                                    router.remember_prompt(k, sid, &served.box_name, prompt_tokens);
                                }
                            } else {
                                router.confirm_route_claim(Some(k), &served.name);
                            }
                        }
                        if route_moved {
                            if let Some(k) = &key {
                                cluster.note_route_move(k);
                            }
                        }
                        holds.route_claim.disarm();
                    }
                    if let Some(k) = &key {
                        router.record_key_usage(k, &served.name, usage.as_ref());
                    }
                }
            }

            let relayed = FinishKind::Relayed {
                end: outcome.end,
                refused: stream_refused,
            };
            ctx.finish(
                &trail,
                Finish {
                    ttfb_ms: outcome.ttfb_ms,
                    ttft_ms: outcome.ttft_ms,
                    dur_ms: Some(outcome.duration_ms),
                    bytes_out: outcome.bytes_out,
                    usage: usage.as_ref(),
                    response: Some(&outcome.tail),
                    ..Finish::new(relayed, Some(status_u16), Some(&served.name))
                },
            );
            drop(target);
        });

        return Ok(start_streaming_relay_cancellable(
            Arc::clone(&state.router),
            backend,
            &up_parts.headers,
            up_body,
            upstream_conn.take(),
            state.read_timeout,
            t0,
            status,
            method == Method::HEAD,
            Some(on_progress),
            Some(force_cancel_rx),
            on_finish,
        ));
    }
}

/// Serve HTTP/1.1 connections on `listener` until `shutdown` becomes `true`.
pub async fn serve_listener(
    listener: TcpListener,
    state: Arc<ProxyState>,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let mut conns = tokio::task::JoinSet::new();

    while !*shutdown.borrow() {
        tokio::select! {
            _ = shutdown.changed() => {}
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, peer_addr)) => {
                        let _ = stream.set_nodelay(true);
                        let peek_stream = socket2::SockRef::from(&stream)
                            .try_clone()
                            .ok()
                            .and_then(|sock| {
                                let std_s: std::net::TcpStream = sock.into();
                                std_s.set_nonblocking(true).ok()?;
                                TcpStream::from_std(std_s).ok()
                            })
                            .map(Arc::new);
                        let state_c = Arc::clone(&state);
                        let header_timeout = state_c
                            .read_timeout
                            .clamp(Duration::from_millis(200), Duration::from_secs(30));
                        let mut shutdown_c = shutdown.clone();
                        conns.spawn(async move {
                            let client_ip = peer_addr.ip();
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let st = Arc::clone(&state_c);
                                let ps = peek_stream.clone();
                                async move { handle_request_with_stream(req, client_ip, st, ps).await }
                            });
                            let conn = hyper::server::conn::http1::Builder::new()
                                .preserve_header_case(true)
                                .title_case_headers(false)
                                .timer(hyper_util::rt::TokioTimer::new())
                                .header_read_timeout(header_timeout)
                                .serve_connection(io, svc);
                            tokio::pin!(conn);
                            tokio::select! {
                                _ = conn.as_mut() => {}
                                _ = shutdown_c.changed() => {
                                    conn.as_mut().graceful_shutdown();
                                    let _ = tokio::time::timeout(Duration::from_secs(2), conn.as_mut()).await;
                                }
                            }
                        });
                    }
                    Err(e) => {
                        // Immediate retry for benign peer-level errors.
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::ConnectionAborted
                                | std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::Interrupted
                                | std::io::ErrorKind::WouldBlock
                        ) {
                            continue;
                        }
                        // Fatal listener-socket errors (EBADF / EINVAL) cannot recover.
                        if e.kind() == std::io::ErrorKind::InvalidInput
                            || e.raw_os_error() == Some(9)
                        {
                            return Err(e);
                        }
                        // Transient resource exhaustion (e.g. EMFILE/ENFILE/ENOMEM): back off
                        // briefly instead of terminating the entire router process.
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                            _ = shutdown.changed() => {}
                        }
                    }
                }
            }
        }

        // Reap finished connection tasks opportunistically.
        while conns.try_join_next().is_some() {}
    }

    // Drain active connections briefly on shutdown; dropping the set aborts stragglers.
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while conns.join_next().await.is_some() {}
    })
    .await;

    Ok(())
}

/// Helper to bind a loopback test listener on `127.0.0.1:0` and return `(SocketAddr, JoinHandle)`.
pub async fn spawn_test_server(
    state: Arc<ProxyState>,
) -> (SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let _ = serve_listener(listener, state, rx).await;
    });
    (addr, tx, handle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use crate::router::test_support::{make_spec, StaticProber};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct FakeSampler;
    impl SamplerApi for FakeSampler {
        fn snapshot(&self) -> Value {
            serde_json::json!({"now": 1.0, "interval_s": 1, "backends": {}})
        }
        fn node_metrics(&self, _box_name: &str) -> Option<crate::types::NodeMetrics> {
            None
        }
        fn raw_progress(&self, _backend_name: &str) -> Option<crate::types::RawProgressCounters> {
            None
        }
    }

    struct FakeDisplay {
        ingest_key: Mutex<Option<String>>,
        last_private: Mutex<Vec<bool>>,
    }
    impl FakeDisplay {
        fn new(key: Option<&str>) -> Self {
            Self {
                ingest_key: Mutex::new(key.map(String::from)),
                last_private: Mutex::new(Vec::new()),
            }
        }
    }
    impl DisplayApi for FakeDisplay {
        fn layouts(&self) -> Vec<&'static str> {
            vec!["rows", "cols"]
        }
        fn state(&self, private: bool) -> Value {
            self.last_private.lock().unwrap().push(private);
            let mut m = serde_json::json!({"enabled": false});
            if private {
                m["url"] = Value::from("http://relay.local/frame");
            }
            serde_json::json!({"layouts": ["rows", "cols"], "layout": "auto", "mirror": m})
        }
        fn frame_rgb(&self, layout: Option<&str>) -> Result<Vec<u8>, String> {
            if layout == Some("bad") {
                return Err("unknown layout".into());
            }
            Ok(vec![1u8; 128 * 64 * 3])
        }
        fn frame_png(&self, layout: Option<&str>) -> Result<Vec<u8>, String> {
            if layout == Some("bad") {
                return Err("unknown layout".into());
            }
            Ok(b"\x89PNG\r\n\x1a\nfake".to_vec())
        }
        fn select(&self, layout: &str) -> Result<Value, String> {
            if !matches!(layout, "auto" | "rows" | "cols") {
                return Err("bad layout".into());
            }
            Ok(serde_json::json!({"layout": layout}))
        }
        fn set_mirror(&self, enabled: bool) -> Value {
            serde_json::json!({"enabled": enabled})
        }
        fn ingest(&self, payload: &Value) -> Result<(), String> {
            if payload.get("node").is_none() {
                return Err("missing node".into());
            }
            Ok(())
        }
        fn ingest_key(&self) -> Option<String> {
            self.ingest_key.lock().unwrap().clone()
        }
    }

    struct MockCluster {
        drained: Mutex<HashSet<String>>,
        worker_follow: Option<(String, String)>,
    }
    #[async_trait]
    impl ClusterApi for MockCluster {
        fn is_drained(&self, backend_name: &str) -> bool {
            self.drained.lock().unwrap().contains(backend_name)
        }
        fn layout_stats(&self) -> Value {
            serde_json::json!({"A": {"borrowed": false, "drained": false}})
        }
        fn cluster_stats(&self) -> Value {
            serde_json::json!({"mode": "tp1", "N": 0})
        }
        async fn node_metrics_override(&self, box_name: &str) -> Option<(u16, Vec<u8>, String)> {
            if let Some((ref worker, ref leader)) = self.worker_follow {
                if box_name == worker {
                    let body = serde_json::to_vec(
                        &serde_json::json!({"error": "worker", "node": worker, "follows": leader}),
                    )
                    .unwrap();
                    return Some((404, body, "application/json".into()));
                }
            }
            None
        }
    }

    async fn http_send(
        addr: SocketAddr,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: Option<&[u8]>,
    ) -> Result<(u16, HeaderMap, Vec<u8>), String> {
        let stream = TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
        let (mut sender, conn) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .map_err(|e| e.to_string())?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut b = Request::builder()
            .method(method)
            .uri(uri)
            .header(http::header::HOST, addr.to_string());
        for &(k, v) in headers {
            b = b.header(k, v);
        }
        let payload = body.map(Bytes::copy_from_slice).unwrap_or_default();
        if body.is_some() {
            b = b.header(http::header::CONTENT_LENGTH, payload.len().to_string());
            if !headers
                .iter()
                .any(|(k, _)| k.eq_ignore_ascii_case("content-type"))
            {
                b = b.header(http::header::CONTENT_TYPE, "application/json");
            }
        }
        let req = b.body(Full::new(payload)).map_err(|e| e.to_string())?;
        let resp = sender.send_request(req).await.map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let hdrs = resp.headers().clone();
        let collected = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| format!("body read error: {e}"))?;
        Ok((status, hdrs, collected.to_bytes().to_vec()))
    }

    /// Minimal programmable HTTP/1.1 stub backend using raw TCP for exact cut/refusal/delay behavior.
    struct StubBackend {
        addr: SocketAddr,
        mode: Arc<Mutex<String>>,
        seen_paths: Arc<Mutex<Vec<(String, String)>>>,
        last_req_id: Arc<Mutex<Option<String>>>,
        shutdown_tx: watch::Sender<bool>,
    }

    impl StubBackend {
        async fn start(tag: &'static str, require_key: Option<&'static str>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mode = Arc::new(Mutex::new("ok".to_string()));
            let seen_paths = Arc::new(Mutex::new(Vec::new()));
            let last_req_id = Arc::new(Mutex::new(None));
            let (tx, mut rx) = watch::channel(false);

            let mode_c = Arc::clone(&mode);
            let seen_c = Arc::clone(&seen_paths);
            let rid_c = Arc::clone(&last_req_id);

            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = rx.changed() => {
                            if *rx.borrow() { break; }
                        }
                        res = listener.accept() => {
                            let Ok((mut sock, _)) = res else { break; };
                            let mode_cc = Arc::clone(&mode_c);
                            let seen_cc = Arc::clone(&seen_c);
                            let rid_cc = Arc::clone(&rid_c);
                            tokio::spawn(async move {
                                let mut buf = vec![0u8; 65536];
                                let Ok(n) = sock.read(&mut buf).await else { return; };
                                if n == 0 { return; }
                                let raw = String::from_utf8_lossy(&buf[..n]);
                                let mut lines = raw.split("\r\n");
                                let req_line = lines.next().unwrap_or("");
                                let mut parts = req_line.split_whitespace();
                                let meth = parts.next().unwrap_or("GET").to_string();
                                let path = parts.next().unwrap_or("/").to_string();

                                let mut auth_ok = require_key.is_none();
                                for line in lines {
                                    if line.is_empty() { break; }
                                    if let Some((k, v)) = line.split_once(':') {
                                        if k.eq_ignore_ascii_case("x-ds41-request-id") {
                                            *rid_cc.lock().unwrap() = Some(v.trim().to_string());
                                        }
                                        if let Some(rk) = require_key {
                                            if k.eq_ignore_ascii_case("authorization")
                                                && v.trim() == format!("Bearer {rk}")
                                            {
                                                auth_ok = true;
                                            }
                                        }
                                    }
                                }

                                if path == "/health" {
                                    let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 15\r\nConnection: close\r\n\r\n{\"status\":\"ok\"}").await;
                                    return;
                                }

                                seen_cc.lock().unwrap().push((meth.clone(), path.clone()));

                                if !auth_ok {
                                    let _ = sock.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: 24\r\nConnection: close\r\n\r\n{\"error\":\"unauthorized\"}").await;
                                    return;
                                }

                                if path == "/metrics.json" {
                                    let body = serde_json::json!({
                                        "group": tag,
                                        "gauges": {"requests_running": 1},
                                        "recent_requests": [{"prompt_tail": "secret-tail", "id": 1}]
                                    }).to_string();
                                    let resp = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body);
                                    let _ = sock.write_all(resp.as_bytes()).await;
                                    return;
                                }

                                let cur_mode = mode_cc.lock().unwrap().clone();
                                match cur_mode.as_str() {
                                    "drop" => {
                                        let _ = sock.shutdown().await;
                                    }
                                    "timeout" => {
                                        tokio::time::sleep(Duration::from_millis(500)).await;
                                    }
                                    "cut" => {
                                        // Declare Content-Length 100, send only 7 bytes, then close!
                                        let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\npartial").await;
                                        let _ = sock.shutdown().await;
                                    }
                                    "cut_400" => {
                                        let _ = sock.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\npart").await;
                                        let _ = sock.shutdown().await;
                                    }
                                    "refuse_400" => {
                                        let body = r#"{"error":{"message":"admission declined","reason":"memory_refused"}}"#;
                                        let resp = format!("HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body);
                                        let _ = sock.write_all(resp.as_bytes()).await;
                                    }
                                    "sse_refuse" => {
                                        let sse = concat!(
                                            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n",
                                            "event: error\ndata: {\"error\":{\"message\":\"prefill declined\",\"reason\":\"memory_refused\"}}\n\n"
                                        );
                                        let resp = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", sse.len(), sse);
                                        let _ = sock.write_all(resp.as_bytes()).await;
                                    }
                                    "sse_ok" => {
                                        let resp = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
                                        let _ = sock.write_all(resp.as_bytes()).await;
                                        tokio::time::sleep(Duration::from_millis(25)).await;
                                        let _ = sock.write_all(b"data: chunk1\n\n").await;
                                        tokio::time::sleep(Duration::from_millis(25)).await;
                                        let _ = sock.write_all(b"data: chunk2\n\n").await;
                                    }
                                    "hold_stream" => {
                                        let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n").await;
                                        let _ = sock.write_all(b"data: first\n\n").await;
                                        tokio::time::sleep(Duration::from_secs(2)).await;
                                        let _ = sock.write_all(b"data: second\n\n").await;
                                    }
                                    _ => {
                                        let body = serde_json::json!({
                                            "group": tag,
                                            "path": path,
                                            "usage": {"prompt_tokens": 5, "completion_tokens": 3, "prompt_tokens_details": {"cached_tokens": 2}}
                                        }).to_string();
                                        let resp = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body);
                                        let _ = sock.write_all(resp.as_bytes()).await;
                                    }
                                }
                            });
                        }
                    }
                }
            });

            Self {
                addr,
                mode,
                seen_paths,
                last_req_id,
                shutdown_tx: tx,
            }
        }

        fn stop(&self) {
            let _ = self.shutdown_tx.send(true);
        }
    }

    #[tokio::test]
    async fn test_routes_display_off_and_security_boundaries() {
        let sa = StubBackend::start("A", None).await;
        let sb = StubBackend::start("B", None).await;
        let specs = vec![
            make_spec("A", sa.addr.port(), "studio1"),
            make_spec("B", sb.addr.port(), "studio2"),
        ];
        let router = Router::builder(specs)
            .api_key(Some("router-secret".into()))
            .prober(StaticProber::new(&[("A", true), ("B", true)]))
            .build();
        let state = Arc::new(ProxyState::new(Arc::clone(&router)));
        let (addr, tx, handle) = spawn_test_server(state).await;

        // GET / -> 302 /dashboard
        let (st, hdrs, _) = http_send(addr, "GET", "/", &[], None).await.unwrap();
        assert_eq!(st, 302);
        assert_eq!(hdrs.get("location").unwrap(), "/dashboard");

        // GET /health -> 200 {"status":"ok"}
        let (st, _, raw) = http_send(addr, "GET", "/health", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert_eq!(serde_json::from_slice::<Value>(&raw).unwrap(), serde_json::json!({"status": "ok"}));

        // GET /router.json and /stats.json (must not leak secret!)
        let (st, _, raw) = http_send(addr, "GET", "/router.json", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert!(serde_json::from_slice::<Value>(&raw).unwrap().get("groups").is_some());

        let (st, _, raw) = http_send(addr, "GET", "/stats.json", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert!(!String::from_utf8_lossy(&raw).contains("router-secret"));

        // GET /backends.json when sampler is None -> 503
        let (st, _, _) = http_send(addr, "GET", "/backends.json", &[], None).await.unwrap();
        assert_eq!(st, 503);

        // Embedded dashboard static files & strict traversal 404s
        let (st, hdrs, raw) = http_send(addr, "GET", "/dashboard", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert!(hdrs["content-type"].to_str().unwrap().contains("text/html"));
        assert!(!raw.is_empty());

        let (st, hdrs, _) = http_send(addr, "GET", "/dashboard/app.js", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert!(hdrs["content-type"].to_str().unwrap().contains("javascript"));

        let (st, hdrs, _) = http_send(addr, "GET", "/dashboard/style.css", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert!(hdrs["content-type"].to_str().unwrap().contains("text/css"));

        for bad in [
            "/dashboard/../proxy.py",
            "/dashboard/%2e%2e/proxy.py",
            "/dashboard/missing.js",
            "/dashboard/sub\\file",
        ] {
            let (st, _, _) = http_send(addr, "GET", bad, &[], None).await.unwrap();
            assert_eq!(st, 404, "bad path {bad}");
        }

        // /v1/cache* and /v1/internal* -> 404, never forwarded!
        for (m, p) in [
            ("GET", "/v1/cache/status"),
            ("POST", "/v1/cache/rdma/offer"),
            ("GET", "/v1/internal/mode"),
            ("POST", "/v1/internal/mode"),
            ("GET", "/%2e/v1/internal/mode"),
        ] {
            let (st, _, _) = http_send(addr, m, p, &[], Some(b"{}")).await.unwrap();
            assert_eq!(st, 404, "{m} {p}");
        }

        // Display routes when display is None -> ALWAYS 404, never forwarded!
        for (m, p) in [
            ("GET", "/display/state.json"),
            ("GET", "/display/frame.png"),
            ("GET", "/display/frame.rgb"),
            ("POST", "/display/select"),
            ("POST", "/display/mirror"),
            ("POST", "/layout"),
            ("POST", "/ingest"),
        ] {
            let (st, _, _) = http_send(
                addr,
                m,
                p,
                &[("X-Api-Key", "ingest-secret")],
                if m == "POST" { Some(br#"{"layout":"rows"}"#) } else { None },
            )
            .await
            .unwrap();
            assert_eq!(st, 404, "display off {m} {p}");
        }

        // Verify backends saw ZERO requests from any of the above!
        assert!(sa.seen_paths.lock().unwrap().is_empty());
        assert!(sb.seen_paths.lock().unwrap().is_empty());

        // Pin group known + unknown
        let (st, hdrs, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[("X-DS41-Pin-Group", "B")],
            Some(br#"{"messages":[{"role":"user","content":"pin"}]}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        assert_eq!(hdrs["x-ds41-group"].to_str().unwrap(), "B");
        assert_eq!(sb.last_req_id.lock().unwrap().as_deref().map(str::len), Some(16));

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[("X-DS41-Pin-Group", "UNKNOWN")],
            Some(br#"{"messages":[{"role":"user","content":"bad-pin"}]}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 400);

        // Reject Transfer-Encoding: chunked on POST with 400 + Connection: close
        let mut raw_sock = TcpStream::connect(addr).await.unwrap();
        raw_sock
            .write_all(b"POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n")
            .await
            .unwrap();
        let mut rbuf = vec![0u8; 4096];
        let n = raw_sock.read(&mut rbuf).await.unwrap();
        let rtxt = String::from_utf8_lossy(&rbuf[..n]);
        assert!(rtxt.starts_with("HTTP/1.1 400"), "got {rtxt}");

        let _ = tx.send(true);
        let _ = handle.await;
        sa.stop();
        sb.stop();
    }

    #[tokio::test]
    async fn test_display_sampler_node_metrics_and_auth() {
        let sa = StubBackend::start("A", Some("router-secret")).await;
        let specs = vec![
            make_spec("A", sa.addr.port(), "studio1"),
        ];
        let router = Router::builder(specs)
            .api_key(Some("router-secret".into()))
            .build();
        let display = Arc::new(FakeDisplay::new(Some("ingest-secret")));
        let cluster = Arc::new(MockCluster {
            drained: Mutex::new(HashSet::new()),
            worker_follow: Some(("studio2".into(), "studio1".into())),
        });
        let state = Arc::new(
            ProxyState::new(Arc::clone(&router))
                .with_sampler(Arc::new(FakeSampler))
                .with_display(display.clone())
                .with_cluster(cluster),
        );
        let (addr, tx, handle) = spawn_test_server(state).await;

        // /backends.json
        let (st, _, raw) = http_send(addr, "GET", "/backends.json", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert_eq!(serde_json::from_slice::<Value>(&raw).unwrap()["interval_s"], 1);

        // /display/state.json (loopback -> private=true)
        let (st, _, raw) = http_send(addr, "GET", "/display/state.json", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert!(serde_json::from_slice::<Value>(&raw).unwrap()["mirror"]["url"].is_string());

        // /display/frame.png & /display/frame.rgb
        let (st, hdrs, raw) = http_send(addr, "GET", "/display/frame.png?layout=rows", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert_eq!(hdrs["content-type"], "image/png");
        assert!(raw.starts_with(b"\x89PNG"));

        let (st, _, _) = http_send(addr, "GET", "/display/frame.rgb?layout=bad", &[], None).await.unwrap();
        assert_eq!(st, 400);

        // /layout requires ingest key EVEN from loopback!
        let (st, _, _) = http_send(addr, "POST", "/layout", &[], Some(br#"{"layout":"rows"}"#)).await.unwrap();
        assert_eq!(st, 401);
        let (st, _, _) = http_send(
            addr,
            "POST",
            "/layout",
            &[("X-Api-Key", "ingest-secret")],
            Some(br#"{"layout":"rows"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);

        // /ingest with unset ingest_key -> 401
        *display.ingest_key.lock().unwrap() = None;
        let (st, _, _) = http_send(
            addr,
            "POST",
            "/ingest",
            &[("X-Api-Key", "ingest-secret")],
            Some(br#"{"node":"studio1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 401);

        // /metrics.json?node=studio1 (loopback preserves recent_requests), studio2 -> 404 worker follows, studio9 -> 404
        let (st, _, raw) = http_send(addr, "GET", "/metrics.json?node=studio1", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert!(serde_json::from_slice::<Value>(&raw).unwrap().get("recent_requests").is_some());

        let (st, _, raw) = http_send(addr, "GET", "/metrics.json?node=studio2", &[], None).await.unwrap();
        assert_eq!(st, 404);
        assert_eq!(serde_json::from_slice::<Value>(&raw).unwrap()["follows"], "studio1");

        let (st, _, _) = http_send(addr, "GET", "/metrics.json?node=studio9", &[], None).await.unwrap();
        assert_eq!(st, 404);

        // Remote feed_allowed & metrics_for_caller stripping unit check
        let remote_ip: IpAddr = "10.254.12.5".parse().unwrap();
        assert!(!feed_allowed(remote_ip, &HeaderMap::new(), Some("router-secret")));
        let stripped = metrics_for_caller(
            br#"{"group":"A","recent_requests":[{"prompt_tail":"secret"}]}"#,
            false,
        );
        assert!(!String::from_utf8_lossy(&stripped).contains("secret"));

        let _ = tx.send(true);
        let _ = handle.await;
        sa.stop();
    }

    #[tokio::test]
    async fn test_node_metrics_ingest_key_auth_strips_recent_requests() {
        let sa = StubBackend::start("A", Some("router-secret")).await;
        let router = Router::builder(vec![make_spec("A", sa.addr.port(), "studio1")])
            .api_key(Some("router-secret".into()))
            .build();
        let display = Arc::new(FakeDisplay::new(Some("ingest-secret")));
        let state = ProxyState::new(Arc::clone(&router)).with_display(display.clone());
        let remote_ip: IpAddr = "10.254.12.2".parse().unwrap();
        let loopback_ip: IpAddr = "127.0.0.1".parse().unwrap();

        let call = |ip: IpAddr, headers: HeaderMap| {
            let st = &state;
            async move {
                let resp = handle_local_get(&headers, "/metrics.json", "node=studio1", ip, st)
                    .await
                    .expect("metrics route matched");
                let status = resp.status().as_u16();
                let body = resp.into_body().collect().await.unwrap().to_bytes();
                (status, body)
            }
        };

        // Missing or wrong X-Api-Key from non-loopback -> 401
        let (st, _) = call(remote_ip, HeaderMap::new()).await;
        assert_eq!(st, 401);
        let mut wrong = HeaderMap::new();
        wrong.insert("x-api-key", HeaderValue::from_static("wrong-key"));
        let (st, _) = call(remote_ip, wrong).await;
        assert_eq!(st, 401);

        // Valid ingest key from non-loopback -> 200 with gauges, recent_requests stripped
        let mut ingest_hdrs = HeaderMap::new();
        ingest_hdrs.insert("x-api-key", HeaderValue::from_static("ingest-secret"));
        let (st, raw) = call(remote_ip, ingest_hdrs.clone()).await;
        assert_eq!(st, 200);
        let val: Value = serde_json::from_slice(&raw).unwrap();
        assert!(val.get("gauges").is_some(), "expected gauges in {val}");
        assert!(
            val.get("recent_requests").is_none(),
            "recent_requests must be stripped for ingest key: {val}"
        );

        // Loopback superuser keeps recent_requests
        let (st, raw) = call(loopback_ip, HeaderMap::new()).await;
        assert_eq!(st, 200);
        let val: Value = serde_json::from_slice(&raw).unwrap();
        assert!(val.get("gauges").is_some());
        assert!(val.get("recent_requests").is_some());

        // Remote caller with unset ingest key -> 401
        *display.ingest_key.lock().unwrap() = None;
        let (st, _) = call(remote_ip, ingest_hdrs).await;
        assert_eq!(st, 401);

        sa.stop();
    }

    #[tokio::test]
    async fn test_refusal_retry_cut_and_client_gone() {
        let sa = StubBackend::start("A", None).await;
        let sb = StubBackend::start("B", None).await;
        let specs = vec![
            make_spec("A", sa.addr.port(), "studio1"),
            make_spec("B", sb.addr.port(), "studio2"),
        ];
        let router = Router::builder(specs)
            .prober(StaticProber::new(&[("A", true), ("B", true)]))
            .build();
        let state = Arc::new(ProxyState::new(Arc::clone(&router)));
        let (addr, tx, handle) = spawn_test_server(state).await;

        // 1. Pin to A and verify refusal retry falls over to B when unpinned
        let (st, hdrs, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[],
            Some(br#"{"messages":[{"role":"user","content":"conv-ref"}]}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        let first_grp = hdrs["x-ds41-group"].to_str().unwrap().to_string();
        let other_grp = if first_grp == "A" { "B" } else { "A" };
        if first_grp == "A" {
            *sa.mode.lock().unwrap() = "refuse_400".into();
        } else {
            *sb.mode.lock().unwrap() = "refuse_400".into();
        }
        let (st, hdrs, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[],
            Some(br#"{"messages":[{"role":"user","content":"conv-ref"}]}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        assert_eq!(hdrs["x-ds41-group"].to_str().unwrap(), other_grp);

        // Both refuse -> returns 400 and restores sticky
        *sa.mode.lock().unwrap() = "refuse_400".into();
        *sb.mode.lock().unwrap() = "refuse_400".into();
        let (st, _, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[],
            Some(br#"{"messages":[{"role":"user","content":"conv-ref"}]}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 400);
        *sa.mode.lock().unwrap() = "ok".into();
        *sb.mode.lock().unwrap() = "ok".into();

        // 2. Deliberate streaming cut -> client gets error (connection aborted without 0\r\n\r\n)
        *sa.mode.lock().unwrap() = "cut".into();
        let res = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[("X-DS41-Pin-Group", "A")],
            Some(br#"{"messages":[{"role":"user","content":"cut-conv"}]}"#),
        )
        .await;
        assert!(res.is_err(), "expected cut error, got {res:?}");
        // Wait briefly for pump task to finish recording
        tokio::time::sleep(Duration::from_millis(50)).await;
        let stats = router.stats(&NoopCluster).await;
        assert_eq!(stats["groups"]["A"]["cut"], 1);
        assert_eq!(stats["groups"]["A"]["inflight"], 0);

        // 3. Truncated buffered 400 -> connection aborted before headers commit
        *sa.mode.lock().unwrap() = "cut_400".into();
        let res400 = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[("X-DS41-Pin-Group", "A")],
            Some(br#"{"messages":[{"role":"user","content":"cut400-conv"}]}"#),
        )
        .await;
        assert!(res400.is_err(), "expected truncated 400 error");
        let stats = router.stats(&NoopCluster).await;
        assert_eq!(stats["groups"]["A"]["cut"], 2);
        assert_eq!(stats["groups"]["A"]["inflight"], 0);

        // 4. Client disconnect mid-stream (client_gone) MUST NOT increment cut!
        *sa.mode.lock().unwrap() = "hold_stream".into();
        {
            let mut raw_sock = TcpStream::connect(addr).await.unwrap();
            let payload = br#"{"messages":[{"role":"user","content":"gone-conv"}]}"#;
            let req = format!(
                "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nX-DS41-Pin-Group: A\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                payload.len()
            );
            raw_sock.write_all(req.as_bytes()).await.unwrap();
            raw_sock.write_all(payload).await.unwrap();
            let mut tmp = [0u8; 512];
            let _ = raw_sock.read(&mut tmp).await.unwrap();
            // Drop socket abruptly mid-stream!
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
        let stats = router.stats(&NoopCluster).await;
        assert_eq!(stats["groups"]["A"]["cut"], 2, "client_gone must not increment cut");
        assert_eq!(stats["groups"]["A"]["inflight"], 0);

        // 5. Pinned group down -> fail-closed 503!
        router.mark_down("A", "test");
        let (st, _, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[("X-DS41-Pin-Group", "A")],
            Some(br#"{"messages":[{"role":"user","content":"pin-down"}]}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 503);

        let _ = tx.send(true);
        let _ = handle.await;
        sa.stop();
        sb.stop();
    }

    #[tokio::test]
    async fn test_sse_refusal_rehome_502_504_and_requests_feed() {
        let sa = StubBackend::start("A", None).await;
        let sb = StubBackend::start("B", None).await;
        let specs = vec![
            make_spec("A", sa.addr.port(), "studio1"),
            make_spec("B", sb.addr.port(), "studio2"),
        ];
        let router = Router::builder(specs)
            .prober(StaticProber::new(&[("A", true), ("B", true)]))
            .build();
        let state = Arc::new(
            ProxyState::new(Arc::clone(&router)).with_read_timeout(Duration::from_millis(120)),
        );
        let (addr, tx, handle) = spawn_test_server(state).await;

        // 1. Seed sticky on A, then trigger SSE memory refusal -> re-homes next request to B!
        let (st, hdrs, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[("X-DS41-Pin-Group", "A")],
            Some(br#"{"messages":[{"role":"user","content":"sse-rehome"}]}"#),
        )
        .await
        .unwrap();
        assert_eq!((st, hdrs["x-ds41-group"].to_str().unwrap()), (200, "A"));

        *sa.mode.lock().unwrap() = "sse_refuse".into();
        let (st, hdrs, raw) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[],
            Some(br#"{"messages":[{"role":"user","content":"sse-rehome"}],"stream":true}"#),
        )
        .await
        .unwrap();
        assert_eq!((st, hdrs["x-ds41-group"].to_str().unwrap()), (200, "A"));
        assert!(String::from_utf8_lossy(&raw).contains("memory_refused"));
        tokio::time::sleep(Duration::from_millis(30)).await;
        *sa.mode.lock().unwrap() = "ok".into();

        // Next turn now routes to B (re-homed!)
        let (st, hdrs, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[],
            Some(br#"{"messages":[{"role":"user","content":"sse-rehome"}]}"#),
        )
        .await
        .unwrap();
        assert_eq!((st, hdrs["x-ds41-group"].to_str().unwrap()), (200, "B"));

        // 2. Upstream drop after request sent -> 502, timeout -> 504
        *sa.mode.lock().unwrap() = "drop".into();
        let (st, _, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[("X-DS41-Pin-Group", "A")],
            Some(br#"{"messages":[{"role":"user","content":"drop-test"}]}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 502);

        *sa.mode.lock().unwrap() = "timeout".into();
        let (st, _, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[("X-DS41-Pin-Group", "A")],
            Some(br#"{"messages":[{"role":"user","content":"timeout-test"}]}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 504);
        *sa.mode.lock().unwrap() = "ok".into();

        // 3. Bare /metrics.json forwards to backend; /requests.json returns feed with prompt_tail
        let (st, _, raw) = http_send(addr, "GET", "/metrics.json", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert!(serde_json::from_slice::<Value>(&raw).unwrap().get("gauges").is_some());

        let (st, _, raw) = http_send(addr, "GET", "/requests.json?limit=5", &[], None)
            .await
            .unwrap();
        assert_eq!(st, 200);
        let feed_json = serde_json::from_slice::<Value>(&raw).unwrap();
        assert!(!feed_json["recent"].as_array().unwrap().is_empty());
        assert_eq!(feed_json["recent"][0]["path"], "/metrics.json");
        assert_eq!(feed_json["recent"][1]["prompt_tail"], "[user] timeout-test");

        let stats = router.stats(&NoopCluster).await;
        assert_eq!(stats["groups"]["A"]["refused"], 1);
        assert_eq!(stats["groups"]["A"]["s5xx"], 2);
        assert_eq!(stats["groups"]["A"]["inflight"], 0);
        let reqs_before = stats["total"]["windows"]["1m"]["requests"].as_u64().unwrap();
        let errs_before = stats["total"]["windows"]["1m"]["errors"].as_u64().unwrap();

        // 3b. Prometheus /metrics (including trailing slash / case / query variants) returns 404 locally
        // without polluting /requests.json or error counters.
        for metrics_path in [
            "/metrics",
            "/metrics/",
            "//metrics",
            "/METRICS",
            "/metrics?format=prometheus",
        ] {
            let (st, _, _) = http_send(addr, "GET", metrics_path, &[], None)
                .await
                .unwrap();
            assert_eq!(st, 404, "expected 404 for {metrics_path}");
        }
        let (st, _, raw) = http_send(addr, "GET", "/requests.json?limit=5", &[], None)
            .await
            .unwrap();
        assert_eq!(st, 200);
        let feed_after = serde_json::from_slice::<Value>(&raw).unwrap();
        assert_eq!(feed_after["recent"][0]["path"], "/metrics.json");
        assert!(feed_after["recent"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["path"] != "/metrics"));
        let stats_after = router.stats(&NoopCluster).await;
        assert_eq!(
            stats_after["total"]["windows"]["1m"]["requests"].as_u64().unwrap(),
            reqs_before
        );
        assert_eq!(
            stats_after["total"]["windows"]["1m"]["errors"].as_u64().unwrap(),
            errs_before
        );

        // 4. Down backend on /metrics.json?node=studio2 returns 503
        sb.stop();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let (st, _, _) = http_send(addr, "GET", "/metrics.json?node=studio2", &[], None)
            .await
            .unwrap();
        assert_eq!(st, 503);

        let _ = tx.send(true);
        let _ = handle.await;
        sa.stop();
    }

    #[tokio::test]
    async fn test_ablation_uncached_key_hooks_dur_ms_recovery_and_client_gone() {
        let sa = StubBackend::start("A", None).await;
        let sb = StubBackend::start("B", None).await;
        let specs = vec![
            make_spec("A", sa.addr.port(), "studio1"),
            make_spec("B", sb.addr.port(), "studio2"),
        ];
        let now_clk = Arc::new(Mutex::new(1000.0f64));
        let now_c = Arc::clone(&now_clk);
        let router = Router::builder(specs)
            .clock(Arc::new(move || *now_c.lock().unwrap()))
            .prober(StaticProber::new(&[("A", true), ("B", true)]))
            .build();

        struct RecordingCluster {
            admitted: Mutex<HashSet<String>>,
            hold_recovery: Mutex<bool>,
            recovery_notify: Arc<tokio::sync::Notify>,
            wait_calls: Mutex<Vec<(usize, usize, Option<String>)>>,
            begin_calls: Mutex<Vec<(String, bool)>>,
            finish_calls: Mutex<Vec<String>>,
            fail_wait_admission: Mutex<Option<String>>,
            clk: Arc<Mutex<f64>>,
        }
        #[async_trait]
        impl ClusterApi for RecordingCluster {
            fn leader_name(&self) -> Option<String> {
                Some("A".to_string())
            }
            fn admits(&self, name: &str) -> bool {
                self.admitted.lock().unwrap().contains(name)
            }
            fn switcher_active(&self) -> bool {
                true
            }
            async fn wait_admission(
                &self,
                prompt_tokens: usize,
                uncached_tokens: usize,
                tp1_only: Option<&str>,
                cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
                _max_wait: Duration,
            ) -> Result<u64, String> {
                self.wait_calls.lock().unwrap().push((
                    prompt_tokens,
                    uncached_tokens,
                    tp1_only.map(String::from),
                ));
                let fail_reason = self.fail_wait_admission.lock().unwrap().clone();
                if let Some(reason) = fail_reason {
                    if reason == "wait_cancel" {
                        if let Some(rx) = cancel_rx {
                            let _ = rx.await;
                            return Err("client_gone".to_string());
                        }
                    }
                    *self.clk.lock().unwrap() += 0.05;
                    return Err(reason);
                }
                Ok(0)
            }
            fn should_hold_recovery(&self) -> bool {
                *self.hold_recovery.lock().unwrap()
            }
            async fn wait_recovery(
                &self,
                _cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
            ) -> Result<u64, String> {
                if !*self.hold_recovery.lock().unwrap() {
                    return Err("no_recovery".to_string());
                }
                self.recovery_notify.notified().await;
                Ok(25)
            }
            fn begin_key_request(&self, key: &str, exportable: bool) {
                self.begin_calls.lock().unwrap().push((key.to_string(), exportable));
            }
            fn finish_key_request(&self, key: &str) {
                self.finish_calls.lock().unwrap().push(key.to_string());
            }
        }

        let notify = Arc::new(tokio::sync::Notify::new());
        let cluster = Arc::new(RecordingCluster {
            admitted: Mutex::new(HashSet::from(["A".to_string()])),
            hold_recovery: Mutex::new(false),
            recovery_notify: notify.clone(),
            wait_calls: Mutex::new(Vec::new()),
            begin_calls: Mutex::new(Vec::new()),
            finish_calls: Mutex::new(Vec::new()),
            fail_wait_admission: Mutex::new(None),
            clk: now_clk.clone(),
        });

        let state = Arc::new(ProxyState::new(Arc::clone(&router)).with_cluster(cluster.clone()));
        let (addr, tx, handle) = spawn_test_server(state).await;

        // 1. Ablation request stays eligible for TP2/TP4 (tp1_only = None) and triggers begin/finish key hooks.
        let body_ablation = br#"{"ablation":true,"messages":[{"role":"user","content":"ablate-only"}]}"#;
        let (st, hdrs, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(body_ablation))
            .await
            .unwrap();
        assert_eq!(st, 200);
        assert_eq!(hdrs["x-ds41-group"].to_str().unwrap(), "A");
        tokio::time::sleep(Duration::from_millis(20)).await;
        {
            let wc = cluster.wait_calls.lock().unwrap();
            assert_eq!(wc[0].2.as_deref(), None);
            assert_eq!(wc[0].0, wc[0].1);
            assert_eq!(cluster.begin_calls.lock().unwrap().len(), 1);
            assert!(cluster.begin_calls.lock().unwrap()[0].1);
            assert_eq!(cluster.finish_calls.lock().unwrap().len(), 1);
        }

        // 2. Turn 1 -> Turn 2 on same conversation benefits from leader prompt credit -> uncached < prompt_tokens!
        let body1 = br#"{"messages":[{"role":"user","content":"credit-turn-1"}]}"#;
        let (st, hdrs, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(body1))
            .await
            .unwrap();
        assert_eq!(st, 200);
        assert_eq!(hdrs["x-ds41-group"].to_str().unwrap(), "A");
        tokio::time::sleep(Duration::from_millis(20)).await;

        let body2 = br#"{"messages":[{"role":"user","content":"credit-turn-1"},{"role":"assistant","content":"ok"},{"role":"user","content":"turn-2"}]}"#;
        let (st, _, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(body2))
            .await
            .unwrap();
        assert_eq!(st, 200);
        {
            let wc = cluster.wait_calls.lock().unwrap();
            assert!(wc[2].1 < wc[2].0, "uncached={} should be < prompt={}", wc[2].1, wc[2].0);
            assert_eq!(wc[2].2, None);
        }

        // 3. Wait admission error logs nonzero dur_ms!
        *cluster.fail_wait_admission.lock().unwrap() = Some("hold_timeout".to_string());
        let (st, _, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(body2))
            .await
            .unwrap();
        assert_eq!(st, 503);
        let (_, _, raw_req) = http_send(addr, "GET", "/requests.json?limit=1", &[], None)
            .await
            .unwrap();
        let req_json = serde_json::from_slice::<Value>(&raw_req).unwrap();
        assert!(req_json["recent"][0]["dur_ms"].as_f64().unwrap() >= 40.0);
        *cluster.fail_wait_admission.lock().unwrap() = None;

        // 4. Recovery hold: no admitted backend -> holds in wait_recovery -> opens A and wakes -> 200!
        cluster.admitted.lock().unwrap().clear();
        *cluster.hold_recovery.lock().unwrap() = true;
        let fut = http_send(addr, "POST", "/v1/chat/completions", &[], Some(body2));
        tokio::pin!(fut);
        tokio::select! {
            _ = &mut fut => panic!("should be parked in wait_recovery"),
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
        cluster.admitted.lock().unwrap().insert("A".to_string());
        *cluster.hold_recovery.lock().unwrap() = false;
        notify.notify_waiters();
        let (st, hdrs, _) = fut.await.unwrap();
        assert_eq!(st, 200);
        assert_eq!(hdrs["x-ds41-group"].to_str().unwrap(), "A");

        // 5. Client disconnect while held in wait_admission cleanly cancels and clears inflight,
        //    and peek_client_gone monitor fires cancel_rx on AdmissionQueue.
        *cluster.fail_wait_admission.lock().unwrap() = Some("wait_cancel".to_string());
        {
            let mut raw_sock = TcpStream::connect(addr).await.unwrap();
            let req = format!(
                "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                body2.len()
            );
            raw_sock.write_all(req.as_bytes()).await.unwrap();
            raw_sock.write_all(body2).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
            drop(raw_sock);
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        let (_, _, raw_req) = http_send(addr, "GET", "/requests.json?limit=1", &[], None)
            .await
            .unwrap();
        let req_json = serde_json::from_slice::<Value>(&raw_req).unwrap();
        assert_eq!(req_json["inflight"], serde_json::json!([]));

        // Verify spawn_client_gone_monitor (peek_client_gone) wires TCP EOF into cancel_rx -> client_gone
        let probe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let probe_addr = probe_listener.local_addr().unwrap();
        let client_sock = TcpStream::connect(probe_addr).await.unwrap();
        let (server_sock, _) = probe_listener.accept().await.unwrap();
        let server_arc = Arc::new(server_sock);
        let cancel_rx = spawn_client_gone_monitor(Some(&server_arc));
        let q = crate::cluster::admission::AdmissionQueue::new(1.0, 2.0, 5.0, 4).unwrap();
        q.begin_hold();
        drop(client_sock);
        let res = q
            .wait_with_prompt(crate::cluster::admission::ReqKind::Switch, None, cancel_rx)
            .await;
        assert_eq!(res, Err("client_gone".to_string()));

        let _ = tx.send(true);
        let _ = handle.await;
        sa.stop();
        sb.stop();
    }

    #[tokio::test]
    async fn f13_a_group_formed_between_the_barred_set_and_the_pick_is_refused() {
        use std::sync::atomic::AtomicBool;
        let backend = StubBackend::start("A", None).await;
        let router = Router::builder(vec![make_spec("A", backend.addr.port(), "studio1")])
            .prober(StaticProber::new(&[("A", true)]))
            .build();

        /// A becomes a group leader this prompt is barred from while the router is picking:
        /// after the barred set was read, before the route slot is held.
        #[derive(Default)]
        struct FormsDuringThePick(AtomicBool);
        #[async_trait]
        impl ClusterApi for FormsDuringThePick {
            fn switcher_active(&self) -> bool {
                true
            }
            fn is_drained(&self, _backend_name: &str) -> bool {
                self.0.store(true, Ordering::SeqCst);
                false
            }
            fn barred_backends(
                &self,
                _home: Option<&str>,
                _prompt_tokens: usize,
                _uncached_tokens: usize,
                _tp1_only: Option<&str>,
            ) -> Vec<String> {
                if self.0.load(Ordering::SeqCst) {
                    vec!["A".to_string()]
                } else {
                    Vec::new()
                }
            }
        }

        let cluster = Arc::new(FormsDuringThePick::default());
        let state = Arc::new(ProxyState::new(Arc::clone(&router)).with_cluster(cluster.clone()));
        let (addr, tx, handle) = spawn_test_server(state).await;
        let body = br#"{"messages":[{"role":"user","content":"cold prompt"}]}"#;
        let (status, _, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(body))
            .await
            .unwrap();
        let _ = tx.send(true);
        let _ = handle.await;
        backend.stop();

        assert!(cluster.0.load(Ordering::SeqCst));
        assert_eq!(status, 503, "the leader that formed during the pick is barred");
        assert_eq!(router.total_inflight(), 0, "the refused pick holds no slot");
    }

    #[tokio::test]
    async fn f13_a_retry_never_lands_on_a_leader_the_prompt_is_barred_from() {
        let sa = StubBackend::start("A", None).await;
        let sb = StubBackend::start("B", None).await;
        let specs = vec![
            make_spec("A", sa.addr.port(), "studio1"),
            make_spec("B", sb.addr.port(), "studio2"),
        ];
        let router = Router::builder(specs)
            .prober(StaticProber::new(&[("A", true), ("B", true)]))
            .build();

        struct BarringCluster {
            barred: Mutex<Vec<String>>,
            homes: Mutex<Vec<Option<String>>>,
        }
        #[async_trait]
        impl ClusterApi for BarringCluster {
            fn barred_backends(
                &self,
                home: Option<&str>,
                _prompt_tokens: usize,
                _uncached_tokens: usize,
                _tp1_only: Option<&str>,
            ) -> Vec<String> {
                self.homes.lock().unwrap().push(home.map(String::from));
                self.barred.lock().unwrap().clone()
            }
        }
        let cluster = Arc::new(BarringCluster {
            barred: Mutex::new(Vec::new()),
            homes: Mutex::new(Vec::new()),
        });
        let state = Arc::new(ProxyState::new(Arc::clone(&router)).with_cluster(cluster.clone()));
        let (addr, tx, handle) = spawn_test_server(state).await;
        let body = br#"{"messages":[{"role":"user","content":"oversized"}]}"#;
        let served_by = |hdrs: &HeaderMap| hdrs["x-ds41-group"].to_str().unwrap().to_string();

        let pin = [(PIN_GROUP_HEADER, "A")];
        let (st, hdrs, _) = http_send(addr, "POST", "/v1/chat/completions", &pin, Some(body))
            .await
            .unwrap();
        assert_eq!((st, served_by(&hdrs)), (200, "A".to_string()));
        assert_eq!(cluster.homes.lock().unwrap().last(), Some(&Some("A".to_string())), "a pin is the home");

        // The home dies. The other leader is barred for this prompt, so the retry is refused.
        sa.stop();
        tokio::time::sleep(Duration::from_millis(30)).await;
        *cluster.barred.lock().unwrap() = vec!["B".to_string()];
        let (st, _, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(body))
            .await
            .unwrap();
        assert_eq!(st, 503);
        assert_eq!(cluster.homes.lock().unwrap().last(), Some(&Some("A".to_string())));

        // Without the bar the same retry reaches B.
        cluster.barred.lock().unwrap().clear();
        let (st, hdrs, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(body))
            .await
            .unwrap();
        assert_eq!((st, served_by(&hdrs)), (200, "B".to_string()));

        let _ = tx.send(true);
        let _ = handle.await;
        sb.stop();
    }

    #[tokio::test]
    async fn f13_credit_is_judged_again_for_the_leader_that_serves_after_the_wait() {
        let sa = StubBackend::start("A", None).await;
        let sb = StubBackend::start("B", None).await;
        let specs = vec![
            make_spec("A", sa.addr.port(), "studio1"),
            make_spec("B", sb.addr.port(), "studio2"),
        ];
        let router = Router::builder(specs)
            .prober(StaticProber::new(&[("A", true), ("B", true)]))
            .build();

        /// The layout changes while the request waits: its leader is A before, B after.
        struct RelayoutCluster {
            leader: Mutex<&'static str>,
            relayout_on_wait: Mutex<bool>,
            waited: Mutex<Vec<(usize, usize)>>,
            judged: Mutex<Vec<(usize, usize)>>,
        }
        #[async_trait]
        impl ClusterApi for RelayoutCluster {
            fn leader_name(&self) -> Option<String> {
                Some(self.leader.lock().unwrap().to_string())
            }
            fn switcher_active(&self) -> bool {
                true
            }
            async fn wait_admission(
                &self,
                prompt_tokens: usize,
                uncached_tokens: usize,
                _tp1_only: Option<&str>,
                _cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
                _max_wait: Duration,
            ) -> Result<u64, String> {
                self.waited.lock().unwrap().push((prompt_tokens, uncached_tokens));
                if *self.relayout_on_wait.lock().unwrap() {
                    *self.leader.lock().unwrap() = "B";
                }
                Ok(0)
            }
            fn barred_backends(
                &self,
                _home: Option<&str>,
                prompt_tokens: usize,
                uncached_tokens: usize,
                _tp1_only: Option<&str>,
            ) -> Vec<String> {
                self.judged.lock().unwrap().push((prompt_tokens, uncached_tokens));
                Vec::new()
            }
        }
        let cluster = Arc::new(RelayoutCluster {
            leader: Mutex::new("A"),
            relayout_on_wait: Mutex::new(false),
            waited: Mutex::new(Vec::new()),
            judged: Mutex::new(Vec::new()),
        });
        let state = Arc::new(ProxyState::new(Arc::clone(&router)).with_cluster(cluster.clone()));
        let (addr, tx, handle) = spawn_test_server(state).await;

        let turn1 = br#"{"messages":[{"role":"user","content":"relayout-turn-1"}]}"#;
        let pin = [(PIN_GROUP_HEADER, "A")];
        let (st, _, _) = http_send(addr, "POST", "/v1/chat/completions", &pin, Some(turn1))
            .await
            .unwrap();
        assert_eq!(st, 200);
        tokio::time::sleep(Duration::from_millis(20)).await;

        *cluster.relayout_on_wait.lock().unwrap() = true;
        let turn2 = br#"{"messages":[{"role":"user","content":"relayout-turn-1"},{"role":"assistant","content":"ok"},{"role":"user","content":"turn-2"}]}"#;
        let (st, _, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(turn2))
            .await
            .unwrap();
        assert_eq!(st, 200);
        let (prompt, before_wait) = *cluster.waited.lock().unwrap().last().unwrap();
        assert!(before_wait < prompt, "A's credit counts while A is the leader");
        assert_eq!(
            cluster.judged.lock().unwrap().last(),
            Some(&(prompt, prompt)),
            "A's credit cannot authorize the prompt once B leads"
        );

        let _ = tx.send(true);
        let _ = handle.await;
        sa.stop();
        sb.stop();
    }

    #[tokio::test]
    async fn admission_rejected_branch_does_not_raise_active_session_demand() {
        use std::sync::atomic::AtomicBool;
        let sa = StubBackend::start("A", None).await;
        let router = Router::builder(vec![make_spec("A", sa.addr.port(), "studio1")])
            .prober(StaticProber::new(&[("A", true)]))
            .build();

        struct RejectSecondCluster(AtomicBool);
        #[async_trait]
        impl ClusterApi for RejectSecondCluster {
            fn switcher_active(&self) -> bool {
                true
            }
            async fn wait_admission(
                &self,
                _prompt_tokens: usize,
                _uncached_tokens: usize,
                _tp1_only: Option<&str>,
                _cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
                _max_wait: Duration,
            ) -> Result<u64, String> {
                if self.0.load(Ordering::SeqCst) {
                    Err("hold_timeout".to_string())
                } else {
                    Ok(0)
                }
            }
        }

        let cluster = Arc::new(RejectSecondCluster(AtomicBool::new(false)));
        let state = Arc::new(ProxyState::new(Arc::clone(&router)).with_cluster(cluster.clone()));
        let (addr, tx, handle) = spawn_test_server(state).await;

        let branch1 = br#"{"messages":[{"role":"user","content":"root"},{"role":"assistant","content":"ok"},{"role":"user","content":"branch-1"}]}"#;
        let (st, _, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(branch1))
            .await
            .unwrap();
        assert_eq!(st, 200);
        assert_eq!(router.active_session_total(), 1);

        // Divergent branch rejected during admission must NOT count toward active session demand.
        cluster.0.store(true, Ordering::SeqCst);
        let branch2 = br#"{"messages":[{"role":"user","content":"root"},{"role":"assistant","content":"ok"},{"role":"user","content":"branch-2"}]}"#;
        let (st, _, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(branch2))
            .await
            .unwrap();
        assert_eq!(st, 503);
        assert_eq!(router.active_session_total(), 1);

        // Once admitted and sent, branch 2 counts as a second active session.
        cluster.0.store(false, Ordering::SeqCst);
        let (st, _, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(branch2))
            .await
            .unwrap();
        assert_eq!(st, 200);
        assert_eq!(router.active_session_total(), 2);

        let _ = tx.send(true);
        let _ = handle.await;
        sa.stop();
    }

    #[test]
    fn sse_usage_tail_retains_refusal_past_tail_window() {
        let mut tail = UsageTail::new(true);
        tail.feed(b"data: {\"error\":{\"message\":\"oom\",\"reason\":\"memory_refused\"}}\n\n");
        let padding = format!(": {}\n", "x".repeat(200));
        for _ in 0..60 {
            tail.feed(padding.as_bytes());
        }
        assert!(tail.has_refusal(), "sticky SSE refusal must survive >8KB trailing comments");
    }

    #[test]
    fn sse_usage_tail_detects_first_token_past_metadata() {
        // Anthropic: message_start + content_block_start + ping must NOT count as first token.
        let mut anth = UsageTail::new(true);
        anth.feed(b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":50}}}\n\n");
        anth.feed(b"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n");
        anth.feed(b"event: ping\ndata: {\"type\":\"ping\"}\n\n");
        assert!(!anth.has_first_token());
        anth.feed(b"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"Hi\"}}\n\n");
        assert!(anth.has_first_token());

        // OpenAI: role-only / empty-content preamble must NOT count as first token.
        let mut oai = UsageTail::new(true);
        oai.feed(b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n");
        assert!(!oai.has_first_token());
        oai.feed(b"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"think\"}}]}\n\n");
        assert!(oai.has_first_token());

        // OpenAI tool_calls metadata-only frame must NOT count; non-empty name/arguments DOES.
        let mut tc = UsageTail::new(true);
        tc.feed(b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"\",\"arguments\":\"\"}}]}}]}\n\n");
        assert!(!tc.has_first_token());
        tc.feed(b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"x\\\":1}\"}}]}}]}\n\n");
        assert!(tc.has_first_token());

        // Responses API delta counts as first token.
        let mut resp = UsageTail::new(true);
        resp.feed(b"data: {\"type\":\"response.created\"}\n\n");
        assert!(!resp.has_first_token());
        resp.feed(b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"A\"}\n\n");
        assert!(resp.has_first_token());

        // Oversized first SSE delta (>64KB) marks first token lost so later small deltas never fake TTFT.
        let mut big = UsageTail::new(true);
        let huge = format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"{}\"}}}}]}}\n\n", "a".repeat(70_000));
        big.feed(huge.as_bytes());
        big.feed(b"data: {\"choices\":[{\"delta\":{\"content\":\"later\"}}]}\n\n");
        assert!(!big.has_first_token());

        // Buffered JSON response never sets first_token_seen.
        let mut buf = UsageTail::new(false);
        buf.feed(br#"{"choices":[{"message":{"role":"assistant","content":"hello"}}]}"#);
        assert!(!buf.has_first_token());
    }

    #[tokio::test]
    async fn proxy_logs_inflight_bytes_in_ttft_vs_ttfb_and_admission_total_ms() {
        use tokio::io::AsyncWriteExt;

        // Custom slow-SSE + buffered-JSON backend.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = listener.local_addr().unwrap();
        let (hold_tx, mut hold_rx) = tokio::sync::mpsc::channel::<()>(1);
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let release_rx_srv = release_rx.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let hold_tx = hold_tx.clone();
                let mut rel = release_rx_srv.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.contains("\"stream\":true") {
                        let _ = sock.write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
                        ).await;
                        // Emit metadata-only preamble first (triggers ttfb_ms, NOT ttft_ms).
                        let pre = b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n";
                        let chunk1 = format!("{:x}\r\n", pre.len());
                        let _ = sock.write_all(chunk1.as_bytes()).await;
                        let _ = sock.write_all(pre).await;
                        let _ = sock.write_all(b"\r\n").await;
                        let _ = sock.flush().await;
                        // Notify test so it can inspect /requests.json inflight bytes_in while streaming.
                        let _ = hold_tx.try_send(());
                        while !*rel.borrow() {
                            if rel.changed().await.is_err() {
                                break;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(35)).await;
                        let tok = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n";
                        let chunk2 = format!("{:x}\r\n", tok.len());
                        let _ = sock.write_all(chunk2.as_bytes()).await;
                        let _ = sock.write_all(tok).await;
                        let _ = sock.write_all(b"\r\n0\r\n\r\n").await;
                    } else {
                        let body = br#"{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":10,"completion_tokens":2}}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                            body.len()
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                        let _ = sock.write_all(body).await;
                    }
                });
            }
        });

        struct HeldCluster(u64);
        #[async_trait]
        impl ClusterApi for HeldCluster {
            async fn wait_admission_for(
                &self,
                _home: Option<&str>,
                _prompt_tokens: usize,
                _uncached_est: usize,
                _client_key: Option<&str>,
                _cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
                _timeout: Duration,
            ) -> Result<u64, String> {
                if self.0 > 0 {
                    tokio::time::sleep(Duration::from_millis(self.0)).await;
                }
                Ok(self.0)
            }
        }

        let router = Router::builder(vec![make_spec("A", backend_addr.port(), "studio1")])
            .prober(StaticProber::new(&[("A", true)]))
            .build();
        let state = Arc::new(ProxyState::new(Arc::clone(&router)).with_cluster(Arc::new(HeldCluster(50))));
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        // 1) Streaming request: verify live inflight bytes_in + phase + max_tokens, then ttft_ms > ttfb_ms and total_ms >= dur_ms + 40.
        let stream_body = br#"{"stream":true,"max_tokens":4096,"messages":[{"role":"user","content":"measure ttft"}]}"#;
        let req_task = tokio::spawn(async move {
            http_send(addr, "POST", "/v1/chat/completions", &[], Some(stream_body)).await.unwrap()
        });
        hold_rx.recv().await.expect("backend received stream request");
        let (_, _, live_raw) = http_send(addr, "GET", "/requests.json?limit=5", &[], None).await.unwrap();
        let live_json: Value = serde_json::from_slice(&live_raw).unwrap();
        let inflight = live_json["inflight"].as_array().unwrap();
        assert_eq!(inflight.len(), 1);
        assert_eq!(inflight[0]["bytes_in"].as_u64(), Some(stream_body.len() as u64));
        assert_eq!(inflight[0]["max_tokens"].as_u64(), Some(4096));
        assert_eq!(inflight[0]["phase"].as_str(), Some("prefilling"));
        assert!(inflight[0]["prompt_tokens_est"].as_u64().unwrap_or(0) > 0);

        let _ = release_tx.send(true);
        let (st, _, _) = req_task.await.unwrap();
        assert_eq!(st, 200);

        let (_, _, rec_raw) = http_send(addr, "GET", "/requests.json?limit=5", &[], None).await.unwrap();
        let rec_json: Value = serde_json::from_slice(&rec_raw).unwrap();
        let stream_row = &rec_json["recent"][0];
        let ttfb = stream_row["ttfb_ms"].as_f64().expect("stream ttfb_ms");
        let ttft = stream_row["ttft_ms"].as_f64().expect("stream ttft_ms");
        let dur = stream_row["dur_ms"].as_f64().expect("stream dur_ms");
        let total = stream_row["total_ms"].as_f64().expect("stream total_ms");
        assert!(ttft > ttfb + 20.0, "ttft_ms ({ttft}) must be recorded after metadata ttfb_ms ({ttfb})");
        assert!(total >= dur + 40.0, "total_ms ({total}) must include 50ms admission hold above dur_ms ({dur})");

        // 2) Buffered JSON request: ttft_ms must be null, total_ms must include admission hold.
        let buf_body = br#"{"stream":false,"messages":[{"role":"user","content":"buffered"}]}"#;
        let (st, _, _) = http_send(addr, "POST", "/v1/chat/completions", &[], Some(buf_body)).await.unwrap();
        assert_eq!(st, 200);
        let (_, _, rec2_raw) = http_send(addr, "GET", "/requests.json?limit=5", &[], None).await.unwrap();
        let rec2_json: Value = serde_json::from_slice(&rec2_raw).unwrap();
        let buf_row = &rec2_json["recent"][0];
        assert!(buf_row["ttft_ms"].is_null(), "buffered JSON must have null ttft_ms, got {:?}", buf_row["ttft_ms"]);
        assert!(buf_row["ttfb_ms"].as_f64().is_some());
        assert!(
            buf_row["total_ms"].as_f64().unwrap() >= buf_row["dur_ms"].as_f64().unwrap() + 40.0,
            "buffered total_ms must include admission hold"
        );

        let _ = tx.send(true);
        let _ = handle.await;
        srv.abort();
    }

    #[tokio::test]
    async fn cluster_mode_endpoint_validates_method_auth_csrf_and_delegates() {
        struct ModeCluster(Mutex<String>);
        #[async_trait]
        impl ClusterApi for ModeCluster {
            fn set_cluster_mode(&self, mode: &str) -> Result<Value, (u16, String)> {
                if !matches!(mode, "auto" | "tp1" | "tp2" | "tp4") {
                    return Err((400, format!("unsupported mode {mode}")));
                }
                *self.0.lock().unwrap() = mode.to_string();
                Ok(serde_json::json!({
                    "ok": true,
                    "manual_mode": mode,
                    "mode": "tp1",
                    "available_modes": ["auto", "tp1", "tp2", "tp4"],
                }))
            }
        }

        let sa = StubBackend::start("A", None).await;
        let router = Router::builder(vec![make_spec("A", sa.addr.port(), "studio1")])
            .prober(StaticProber::new(&[("A", true)]))
            .api_key(Some("router-secret".into()))
            .build();
        let cluster = Arc::new(ModeCluster(Mutex::new("auto".into())));
        let state = Arc::new(ProxyState::new(Arc::clone(&router)).with_cluster(cluster.clone()));
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        let (st, hdrs, _) = http_send(addr, "GET", "/cluster/mode", &[], None).await.unwrap();
        assert_eq!(st, 405);
        assert_eq!(hdrs["allow"].to_str().unwrap(), "POST");

        // Cross-origin / non-JSON CSRF guards on loopback
        let (st, _, _) = http_send(
            addr,
            "POST",
            "/cluster/mode",
            &[("Content-Type", "text/plain")],
            Some(br#"{"mode":"tp1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 415);

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/cluster/mode",
            &[("Content-Type", "application/json"), ("Origin", "http://evil.example")],
            Some(br#"{"mode":"tp1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 403);

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/cluster/mode",
            &[("Content-Type", "application/json"), ("Sec-Fetch-Site", "cross-site")],
            Some(br#"{"mode":"tp1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 403);

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/cluster/mode",
            &[("Content-Type", "application/json")],
            Some(br#"{"mode":123}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 400);

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/cluster/mode",
            &[("Content-Type", "application/json")],
            Some(br#"{"mode":"tp8"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 400);

        let same_origin = format!("http://{addr}");
        let (st, _, body) = http_send(
            addr,
            "POST",
            "/cluster/mode",
            &[
                ("Content-Type", "application/json; charset=utf-8"),
                ("Origin", same_origin.as_str()),
                ("Sec-Fetch-Site", "same-origin"),
            ],
            Some(br#"{"mode":"tp2"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["manual_mode"], "tp2");
        assert_eq!(*cluster.0.lock().unwrap(), "tp2");

        // Non-loopback client requires router API key
        let remote_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote_addr = remote_listener.local_addr().unwrap();
        let remote_state = Arc::clone(&state);
        let remote_task = tokio::spawn(async move {
            for _ in 0..2 {
                let (s, _) = remote_listener.accept().await.unwrap();
                let st_clone = Arc::clone(&remote_state);
                tokio::spawn(async move {
                    let remote_ip = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 5));
                    let svc = hyper::service::service_fn(move |req| {
                        handle_request(req, remote_ip, Arc::clone(&st_clone))
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(s), svc)
                        .await;
                });
            }
        });
        let (st, _, _) = http_send(
            remote_addr,
            "POST",
            "/cluster/mode",
            &[("Content-Type", "application/json")],
            Some(br#"{"mode":"tp4"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 401);
        assert_eq!(*cluster.0.lock().unwrap(), "tp2");

        let (st, _, _) = http_send(
            remote_addr,
            "POST",
            "/cluster/mode",
            &[
                ("Content-Type", "application/json"),
                ("Authorization", "Bearer router-secret"),
            ],
            Some(br#"{"mode":"tp4"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        assert_eq!(*cluster.0.lock().unwrap(), "tp4");
        let _ = remote_task.await;

        assert!(sa.seen_paths.lock().unwrap().is_empty());

        let _ = tx.send(true);
        let _ = handle.await;

        let state_noop = Arc::new(ProxyState::new(Arc::clone(&router)));
        let (addr2, tx2, handle2) = spawn_test_server(state_noop).await;
        let (st, _, _) = http_send(
            addr2,
            "POST",
            "/cluster/mode",
            &[("Content-Type", "application/json")],
            Some(br#"{"mode":"tp1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 404);

        let _ = tx2.send(true);
        let _ = handle2.await;
        sa.stop();
    }

    #[tokio::test]
    async fn cluster_lease_endpoint_validates_method_auth_csrf_and_delegates() {
        type LeaseCall = (String, String, Option<String>, Option<u64>);
        struct LeaseCluster(Mutex<Vec<LeaseCall>>);
        #[async_trait]
        impl ClusterApi for LeaseCluster {
            fn lease_enabled(&self) -> bool {
                true
            }
            fn control_lease(
                &self,
                action: &str,
                node: &str,
                owner: Option<&str>,
                duration_s: Option<u64>,
            ) -> Result<Value, (u16, String)> {
                self.0.lock().unwrap().push((
                    action.to_string(),
                    node.to_string(),
                    owner.map(String::from),
                    duration_s,
                ));
                Ok(serde_json::json!({
                    "ok": true,
                    "action": action,
                    "node": node,
                }))
            }
        }

        let sa = StubBackend::start("S1", None).await;
        let router = Router::builder(vec![make_spec("S1", sa.addr.port(), "studio1")])
            .prober(StaticProber::new(&[("S1", true)]))
            .api_key(Some("router-secret".to_string()))
            .build();
        let cluster = Arc::new(LeaseCluster(Mutex::new(Vec::new())));
        let state = ProxyState::new(Arc::clone(&router)).with_cluster(cluster.clone());
        let (addr, tx, handle) = spawn_test_server(Arc::new(state)).await;

        let (st, _, _) = http_send(addr, "GET", "/cluster/lease", &[], None)
            .await
            .unwrap();
        assert_eq!(st, 405);

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/cluster/lease",
            &[("Content-Type", "text/plain")],
            Some(br#"{"action":"acquire","node":"S1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 415);

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/cluster/lease",
            &[("Content-Type", "application/json"), ("Origin", "http://evil.example")],
            Some(br#"{"action":"acquire","node":"S1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 403);

        for bad in [
            br#"{"action":"bogus","node":"S1"}"#.as_slice(),
            br#"{"action":"acquire","node":"  "}"#.as_slice(),
            br#"{"action":"acquire","node":"S1","duration_s":"1h"}"#.as_slice(),
            br#"{"action":"acquire","node":"S1","unload_model":false}"#.as_slice(),
        ] {
            let (st, _, _) = http_send(
                addr,
                "POST",
                "/cluster/lease",
                &[("Content-Type", "application/json")],
                Some(bad),
            )
            .await
            .unwrap();
            assert_eq!(st, 400, "bad payload should return 400: {}", String::from_utf8_lossy(bad));
        }

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/cluster/lease",
            &[("Content-Type", "application/json")],
            Some(br#"{"action":"acquire","node":"S1","owner":"sam","duration_s":900,"unload_model":true}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/cluster/lease",
            &[("Content-Type", "application/json")],
            Some(br#"{"action":"release","node":"S1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);

        let calls = cluster.0.lock().unwrap().clone();
        assert_eq!(
            calls,
            vec![
                ("acquire".to_string(), "S1".to_string(), Some("sam".to_string()), Some(900)),
                ("release".to_string(), "S1".to_string(), None, None),
            ]
        );

        let _ = tx.send(true);
        let _ = handle.await;

        let state_noop = Arc::new(ProxyState::new(Arc::clone(&router)));
        let (addr2, tx2, handle2) = spawn_test_server(state_noop).await;
        let (st, _, _) = http_send(
            addr2,
            "POST",
            "/cluster/lease",
            &[("Content-Type", "application/json")],
            Some(br#"{"action":"acquire","node":"S1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 404);
        let _ = tx2.send(true);
        let _ = handle2.await;
        sa.stop();
    }

    #[tokio::test]
    async fn proxy_records_stats_history_strips_swarm_headers_and_filters() {
        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = up_listener.local_addr().unwrap();
        let leaked = Arc::new(Mutex::new(Vec::<String>::new()));
        let leaked_c = Arc::clone(&leaked);
        let up_task = tokio::spawn(async move {
            for idx in 0..2 {
                let (sock, _) = up_listener.accept().await.unwrap();
                let leaked_c = Arc::clone(&leaked_c);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let leaked_c = Arc::clone(&leaked_c);
                    async move {
                        for h in ["x-swarm-room", "x-swarm-member", "x-session-id"] {
                            if req.headers().contains_key(h) {
                                leaked_c.lock().unwrap().push(h.to_string());
                            }
                        }
                        let sse: &'static str = if idx == 0 {
                            concat!(
                                "data: {\"id\":\"c1\",\"model\":\"ds4.1\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
                                "data: {\"id\":\"c1\",\"choices\":[],\"usage\":{\"prompt_tokens\":1000,\"prompt_tokens_details\":{\"cached_tokens\":800},\"completion_tokens\":40}}\n\n",
                                "data: [DONE]\n\n"
                            )
                        } else {
                            concat!(
                                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"model\":\"claude-local\",\"usage\":{\"input_tokens\":10,\"cache_read_input_tokens\":10000,\"cache_creation_input_tokens\":500,\"output_tokens\":1}}}\n\n",
                                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
                                "event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":25}}\n\n"
                            )
                        };
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("Content-Type", "text/event-stream")
                                .body(Full::new(Bytes::from_static(sse.as_bytes())))
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(sock), svc)
                    .await;
            }
        });

        let router = Router::builder(vec![make_spec("S1", up_addr.port(), "studio1")])
            .prober(StaticProber::new(&[("S1", true)]))
            .api_key(Some("router-secret".to_string()))
            .build();
        let store = StatsStore::open(None, 0.20).unwrap();
        let now = unix_now_s();
        store.record_power_tick(
            now,
            &[crate::stats::NodePowerSample {
                node: "studio1".to_string(),
                watts: 240.0,
                active: true,
            }],
        );
        let state = Arc::new(
            ProxyState::new(Arc::clone(&router)).with_stats_store(Arc::clone(&store)),
        );
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        let req_body = br#"{"model":"ds4.1","stream":true,"messages":[{"role":"user","content":"hello"}]}"#;
        let (st, _, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[
                ("Content-Type", "application/json"),
                ("User-Agent", "omp/19.4.9"),
                ("X-Swarm-Room", "heeler-test"),
                ("X-Swarm-Member", "sushi-1"),
                ("X-Session-Id", "sess-xyz"),
            ],
            Some(req_body),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        assert!(
            leaked.lock().unwrap().is_empty(),
            "internal swarm/session headers must not leak upstream: {:?}",
            leaked.lock().unwrap()
        );

        // Second request: Anthropic /v1/messages verifying normalized prompt_tokens = input + cache_read + cache_creation
        let anth_body = br#"{"model":"claude-local","stream":true,"messages":[{"role":"user","content":"hi"}]}"#;
        let (st, _, _) = http_send(
            addr,
            "POST",
            "/v1/messages",
            &[
                ("Content-Type", "application/json"),
                ("X-Session-Id", "sess-anth"),
            ],
            Some(anth_body),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);

        // Invalid window returns 400
        let (st, _, _) = http_send(addr, "GET", "/stats/history.json?window=bogus", &[], None)
            .await
            .unwrap();
        assert_eq!(st, 400);

        // Filtered query matches model, swarm, member, and session
        let (st, _, body) = http_send(
            addr,
            "GET",
            "/stats/history.json?window=5m&swarm=heeler-test&member=sushi-1&session=sess-xyz",
            &[],
            None,
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        let rep: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(rep["summary"]["requests"], 1);
        assert_eq!(rep["summary"]["prompt_tokens"], 1000);
        assert_eq!(rep["summary"]["cached_tokens"], 800);
        assert_eq!(rep["summary"]["uncached_tokens"], 200);
        assert_eq!(rep["summary"]["completion_tokens"], 40);
        assert_eq!(rep["by_model"][0]["model"], "ds4.1");
        assert_eq!(rep["by_swarm"][0]["swarm"], "heeler-test");
        assert_eq!(rep["by_swarm"][0]["members"][0]["member"], "sushi-1");
        assert_eq!(rep["by_session"][0]["session_id"], "sess-xyz");
        assert!(rep["summary"]["attributed_active_wh"].as_f64().is_some());

        // Anthropic /v1/messages normalized totals: 10 + 10000 + 500 = 10510 prompt, 10000 cached, 510 uncached
        let (st, _, body) = http_send(
            addr,
            "GET",
            "/stats/history.json?window=5m&session=sess-anth",
            &[],
            None,
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        let anth_rep: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(anth_rep["summary"]["prompt_tokens"], 10510);
        assert_eq!(anth_rep["summary"]["cached_tokens"], 10000);
        assert_eq!(anth_rep["summary"]["uncached_tokens"], 510);
        assert_eq!(anth_rep["summary"]["completion_tokens"], 25);

        // Non-loopback caller must provide router API key for /stats/history.json
        let remote_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote_addr = remote_listener.local_addr().unwrap();
        let remote_state = Arc::clone(&state);
        let remote_task = tokio::spawn(async move {
            for _ in 0..2 {
                let (s, _) = remote_listener.accept().await.unwrap();
                let st_clone = Arc::clone(&remote_state);
                tokio::spawn(async move {
                    let remote_ip = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 9));
                    let svc = service_fn(move |req| {
                        handle_request(req, remote_ip, Arc::clone(&st_clone))
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(s), svc)
                        .await;
                });
            }
        });
        let (st, _, _) = http_send(remote_addr, "GET", "/stats/history.json?window=5m", &[], None)
            .await
            .unwrap();
        assert_eq!(st, 401);
        let (st, _, _) = http_send(
            remote_addr,
            "GET",
            "/stats/history.json?window=5m",
            &[("Authorization", "Bearer router-secret")],
            None,
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        let _ = remote_task.await;

        let _ = tx.send(true);
        let _ = handle.await;
        let _ = up_task.await;
        store.shutdown();

        // Disabled stats store returns 503
        let state_off = Arc::new(ProxyState::new(Arc::clone(&router)));
        let (addr2, tx2, handle2) = spawn_test_server(state_off).await;
        let (st, _, _) = http_send(addr2, "GET", "/stats/history.json?window=7d", &[], None)
            .await
            .unwrap();
        assert_eq!(st, 503);
        let _ = tx2.send(true);
        let _ = handle2.await;
    }

    #[tokio::test]
    async fn proxy_rewrites_live_model_alias_to_primary_model() {
        struct ModelSampler(Option<String>);
        impl SamplerApi for ModelSampler {
            fn snapshot(&self) -> Value {
                serde_json::json!({"now": 1.0, "interval_s": 1, "backends": {}})
            }
            fn node_metrics(&self, _box_name: &str) -> Option<crate::types::NodeMetrics> {
                None
            }
            fn raw_progress(
                &self,
                _backend_name: &str,
            ) -> Option<crate::types::RawProgressCounters> {
                None
            }
            fn primary_loaded_model(&self) -> Option<String> {
                self.0.clone()
            }
        }

        // Mock upstream that validates the exact primary model ID (like sushi) and echoes back raw body.
        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = up_listener.local_addr().unwrap().port();
        let seen_bodies: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_c = Arc::clone(&seen_bodies);
        let up_task = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut sock, _) = up_listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let raw = String::from_utf8_lossy(&buf[..n]).to_string();
                let body = raw.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
                seen_c.lock().unwrap().push(body.clone());
                let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
                let model = parsed
                    .get("model")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let (status, resp_body) = if model == "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw"
                    || model == "Explicit-Model"
                {
                    (
                        "200 OK",
                        format!(r#"{{"id":"c1","model":"{model}","choices":[{{"message":{{"content":"ok"}}}}]}}"#),
                    )
                } else {
                    (
                        "404 Not Found",
                        r#"{"error":{"message":"Unknown model id","type":"model_not_found"}}"#.to_string(),
                    )
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });

        let specs = vec![make_spec("S1", up_port, "studio1")];
        let router = Router::builder(specs.clone())
            .prober(StaticProber::new(&[("S1", true)]))
            .build();

        // 1. Sampler knows the loaded primary model -> "live" and "LIVE" rewrite to it, preserving raw tools order.
        let state = Arc::new(
            ProxyState::new(Arc::clone(&router)).with_sampler(Arc::new(ModelSampler(Some(
                "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw".to_string(),
            )))),
        );
        let (addr, tx, handle) = spawn_test_server(state).await;

        let req_live = br#"{"tools": [ {"z": 1, "a": 2} ], "model": "live", "messages": [{"role":"user","content":"hi live"}]}"#;
        let (st, _, resp) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[("Content-Type", "application/json")],
            Some(req_live),
        )
        .await
        .unwrap();
        assert_eq!(st, 200, "live alias should succeed: {}", String::from_utf8_lossy(&resp));

        // Explicit model ID is forwarded untouched.
        let req_explicit = br#"{"model":"Explicit-Model","messages":[{"role":"user","content":"hi"}]}"#;
        let (st2, _, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[("Content-Type", "application/json")],
            Some(req_explicit),
        )
        .await
        .unwrap();
        assert_eq!(st2, 200);
        let _ = tx.send(true);
        let _ = handle.await;

        // 2. When sampler has no loaded model yet, fallback to sidecar.primary_model.
        let sc_cfg = crate::types::SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string()],
            primary_model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw".to_string(),
            idle_reclaim_s: 60.0,
            backends: BTreeMap::new(),
        };
        let sc_pool = SidecarPool::new(sc_cfg, &specs, None).unwrap();
        let state_fb = Arc::new(
            ProxyState::new(Arc::clone(&router))
                .with_sampler(Arc::new(ModelSampler(None)))
                .with_sidecar(sc_pool),
        );
        let (addr_fb, tx_fb, handle_fb) = spawn_test_server(state_fb).await;
        let req_upper = br#"{"model":"LIVE","messages":[{"role":"user","content":"hi fallback"}]}"#;
        let (st3, _, resp3) = http_send(
            addr_fb,
            "POST",
            "/v1/chat/completions",
            &[("Content-Type", "application/json")],
            Some(req_upper),
        )
        .await
        .unwrap();
        assert_eq!(st3, 200, "sidecar primary_model fallback should succeed: {}", String::from_utf8_lossy(&resp3));
        let _ = tx_fb.send(true);
        let _ = handle_fb.await;
        let _ = up_task.await;

        let bodies = seen_bodies.lock().unwrap();
        assert_eq!(bodies.len(), 3);
        assert_eq!(
            bodies[0],
            r#"{"tools": [ {"z": 1, "a": 2} ], "model": "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw", "messages": [{"role":"user","content":"hi live"}]}"#
        );
        assert_eq!(
            bodies[1],
            r#"{"model":"Explicit-Model","messages":[{"role":"user","content":"hi"}]}"#
        );
        assert_eq!(
            bodies[2],
            r#"{"model":"DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw","messages":[{"role":"user","content":"hi fallback"}]}"#
        );
    }

    #[tokio::test]
    async fn reserved_home_rewait_retries_once_fails_closed_on_error_and_caps_budget() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Clone, Copy)]
        enum Mode {
            /// Race window: home is unreserved right after wait #1, reserved before pick, cleared by wait #2.
            RaceThenClear,
            /// Race window: home becomes reserved before pick and STAYS reserved after wait #2 -> must cap at 1 re-wait.
            RaceThenStillReserved,
            /// Race window: home becomes reserved before pick, then wait #2 returns Err("client_gone").
            RaceThenClientGone,
            /// Budget exhausted: home stays reserved immediately after wait #1 -> must NOT re-wait.
            StillReservedAfterInitialWait,
        }

        struct ScriptedCluster {
            mode: Mode,
            waits: AtomicUsize,
            reserved_checks: AtomicUsize,
        }
        #[async_trait]
        impl ClusterApi for ScriptedCluster {
            async fn wait_admission_for(
                &self,
                _home: Option<&str>,
                _prompt_tokens: usize,
                _uncached_est: usize,
                _client_key: Option<&str>,
                _cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
                _timeout: Duration,
            ) -> Result<u64, String> {
                let n = self.waits.fetch_add(1, Ordering::SeqCst) + 1;
                match (self.mode, n) {
                    (Mode::RaceThenClientGone, 2) => Err("client_gone".to_string()),
                    _ => Ok(1),
                }
            }

            fn is_home_reserved(&self, home: &str) -> bool {
                if home != "A" {
                    return false;
                }
                let c = self.reserved_checks.fetch_add(1, Ordering::SeqCst) + 1;
                match self.mode {
                    Mode::RaceThenClear => c == 2,
                    Mode::RaceThenStillReserved | Mode::RaceThenClientGone => c >= 2,
                    Mode::StillReservedAfterInitialWait => true,
                }
            }
        }

        let sa = StubBackend::start("A", None).await;
        let sb = StubBackend::start("B", None).await;

        for mode in [
            Mode::RaceThenClear,
            Mode::RaceThenStillReserved,
            Mode::RaceThenClientGone,
            Mode::StillReservedAfterInitialWait,
        ] {
            let router = Router::builder(vec![
                make_spec("A", sa.addr.port(), "studio1"),
                make_spec("B", sb.addr.port(), "studio2"),
            ])
            .prober(StaticProber::new(&[("A", true), ("B", true)]))
            .build();
            // Seed sticky home "A" for the parsed routing key of `body`.
            let body = br#"{"messages":[{"role":"user","content":"hello rewait"}]}"#;
            let (parsed_key, _, _) = parse_request(body);
            let skip = HashSet::new();
            let _ = router.pick_route(parsed_key.as_deref(), &skip, false, Some("A"), &[]);
            router.done("A");

            let cluster = Arc::new(ScriptedCluster {
                mode,
                waits: AtomicUsize::new(0),
                reserved_checks: AtomicUsize::new(0),
            });
            let state = Arc::new(ProxyState::new(Arc::clone(&router)).with_cluster(cluster.clone()));
            let (addr, tx, handle) = spawn_test_server(state).await;
            let (st, _, _) = http_send(
                addr,
                "POST",
                "/v1/chat/completions",
                &[("Content-Type", "application/json")],
                Some(body),
            )
            .await
            .unwrap();
            let _ = tx.send(true);
            let _ = handle.await;

            match mode {
                Mode::RaceThenClear | Mode::RaceThenStillReserved => {
                    assert_eq!(st, 200);
                    assert_eq!(
                        cluster.waits.load(Ordering::SeqCst),
                        2,
                        "must re-wait at most once on race window even when home stays reserved"
                    );
                }
                Mode::RaceThenClientGone => {
                    assert_eq!(st, 503, "Err(client_gone) during reserved re-wait must fail closed with 503");
                    assert_eq!(cluster.waits.load(Ordering::SeqCst), 2);
                }
                Mode::StillReservedAfterInitialWait => {
                    assert_eq!(st, 200);
                    assert_eq!(
                        cluster.waits.load(Ordering::SeqCst),
                        1,
                        "must not amplify wait budget when home is already reserved after initial wait"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn node_metrics_non_200_override_strips_recent_requests_for_unauthorized_caller() {
        struct Non200Cluster;
        #[async_trait]
        impl ClusterApi for Non200Cluster {
            async fn node_metrics_override(
                &self,
                _box_name: &str,
            ) -> Option<(u16, Vec<u8>, String)> {
                let body = serde_json::to_vec(&serde_json::json!({
                    "error": "unavailable",
                    "recent_requests": [{"prompt": "secret"}]
                }))
                .unwrap();
                Some((503, body, "application/json".into()))
            }
        }
        let router = Router::builder(vec![make_spec("A", 11311, "boxA")]).build();
        let state = ProxyState::new(Arc::clone(&router)).with_cluster(Arc::new(Non200Cluster));
        let resp = handle_node_metrics("boxA", false, &state).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes();
        let val: Value = serde_json::from_slice(&body).unwrap();
        assert!(val.get("recent_requests").is_none(), "got {val}");
    }

    fn http_response(status: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    /// Stub answering every request with `reply(head)`; records each request head, lowercased.
    async fn raw_stub(
        reply: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> (u16, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_c = Arc::clone(&seen);
        let reply = Arc::new(reply);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let (seen, reply) = (Arc::clone(&seen_c), Arc::clone(&reply));
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 65536];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let head = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
                    seen.lock().unwrap().push(head.clone());
                    let _ = sock.write_all(reply(&head).as_bytes()).await;
                });
            }
        });
        (port, seen)
    }

    fn dead_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    /// One box `S1` whose sidecar on `sidecar_port` serves model `Qwen4`.
    fn sidecar_state(primary_port: u16, sidecar_port: u16) -> ProxyState {
        sidecar_state_at(primary_port, format!("http://127.0.0.1:{sidecar_port}"))
    }

    fn sidecar_state_at(primary_port: u16, sidecar_url: String) -> ProxyState {
        let router = Router::builder(vec![make_spec("S1", primary_port, "studio1")])
            .prober(StaticProber::new(&[("S1", true)]))
            .build();
        let cfg = crate::types::SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 60.0,
            backends: BTreeMap::from([("S1".to_string(), sidecar_url)]),
        };
        let pool = SidecarPool::new(cfg, &router.backend_specs(), None).unwrap();
        ProxyState::new(router).with_sidecar(pool)
    }

    async fn post_chat(addr: SocketAddr, body: &[u8]) -> u16 {
        let send = http_send(addr, "POST", "/v1/chat/completions", &[], Some(body));
        tokio::time::timeout(Duration::from_secs(5), send)
            .await
            .expect("request must finish")
            .unwrap()
            .0
    }

    const QWEN_CHAT: &[u8] = br#"{"model":"Qwen4","messages":[{"role":"user","content":"hi"}]}"#;

    #[tokio::test]
    async fn only_primary_chat_forwards_the_session_key() {
        let (primary, primary_seen) = raw_stub(|_| http_response("200 OK", "{}")).await;
        let (sidecar, sidecar_seen) = raw_stub(|_| http_response("200 OK", "{}")).await;

        let (addr, tx, handle) = spawn_test_server(Arc::new(sidecar_state(primary, sidecar))).await;
        let (st, _, _) = http_send(
            addr,
            "POST",
            "/v1/chat/completions",
            &[
                ("Content-Type", "application/json"),
                ("X-Session-Key", "victim-sid"),
            ],
            Some(QWEN_CHAT),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        let chat_head = |seen: &Arc<Mutex<Vec<String>>>| {
            let seen = seen.lock().unwrap();
            seen.iter()
                .find(|h| h.starts_with("post /v1/chat/completions"))
                .cloned()
                .expect("chat forwarded")
        };
        assert!(!chat_head(&sidecar_seen).contains("x-session-key"));
        let _ = tx.send(true);
        let _ = handle.await;

        let router = Router::builder(vec![make_spec("S1", primary, "studio1")])
            .prober(StaticProber::new(&[("S1", true)]))
            .build();
        let (addr, tx, handle) = spawn_test_server(Arc::new(ProxyState::new(router))).await;
        primary_seen.lock().unwrap().clear();
        assert_eq!(post_chat(addr, QWEN_CHAT).await, 200);
        assert!(chat_head(&primary_seen).contains("x-session-key"));
        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn sidecar_memory_refusal_is_relayed_instead_of_retried_forever() {
        let (primary, _) = raw_stub(|_| http_response("200 OK", "{}")).await;
        let (sidecar, sidecar_seen) = raw_stub(|_| {
            http_response(
                "400 Bad Request",
                r#"{"error":{"reason":"memory_refused"}}"#,
            )
        })
        .await;
        let (addr, tx, handle) = spawn_test_server(Arc::new(sidecar_state(primary, sidecar))).await;
        assert_eq!(post_chat(addr, QWEN_CHAT).await, 400);
        assert_eq!(sidecar_seen.lock().unwrap().len(), 1);
        let (_, _, raw) = http_send(addr, "GET", "/requests.json", &[], None)
            .await
            .unwrap();
        let report: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(report["recent"][0]["refused"], true);
        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn sidecar_connect_failure_keeps_its_feed_row() {
        let (primary, _) = raw_stub(|_| http_response("200 OK", "{}")).await;
        let (addr, tx, handle) =
            spawn_test_server(Arc::new(sidecar_state(primary, dead_port()))).await;
        assert_eq!(post_chat(addr, QWEN_CHAT).await, 502);
        let (_, _, raw) = http_send(addr, "GET", "/requests.json", &[], None)
            .await
            .unwrap();
        let report: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(report["recent"][0]["status"], 502, "got {report}");
        assert_eq!(report["recent"][0]["error"], true);
        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn sidecar_url_the_proxy_cannot_dial_fails_instead_of_retrying_forever() {
        let (primary, _) = raw_stub(|_| http_response("200 OK", "{}")).await;
        let url = format!("https://127.0.0.1:{}", dead_port());
        let (addr, tx, handle) = spawn_test_server(Arc::new(sidecar_state_at(primary, url))).await;
        assert_eq!(post_chat(addr, QWEN_CHAT).await, 502);
        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn merged_models_listing_never_opens_a_feed_row() {
        let feed = Arc::new(RequestFeed::default());
        let rows_during_fetch = Arc::new(Mutex::new(Vec::new()));
        let (feed_c, rows_c) = (Arc::clone(&feed), Arc::clone(&rows_during_fetch));
        let (port, _) = raw_stub(move |_| {
            rows_c
                .lock()
                .unwrap()
                .push(feed_c.snapshot(10).inflight.len());
            http_response("200 OK", r#"{"object":"list","data":[{"id":"Qwen4"}]}"#)
        })
        .await;
        let state = sidecar_state(port, port).with_feed(feed);
        let (addr, tx, handle) = spawn_test_server(Arc::new(state)).await;
        let (status, _, _) = http_send(addr, "GET", "/v1/models", &[], None)
            .await
            .unwrap();
        assert_eq!(status, 200);
        let rows = rows_during_fetch.lock().unwrap().clone();
        assert!(
            !rows.is_empty() && rows.iter().all(|&n| n == 0),
            "rows {rows:?}"
        );
        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn connect_failure_reverts_the_route_claim_before_the_next_pick() {
        struct StickyProbe {
            router: Arc<Router>,
            key: String,
            homes: Mutex<Vec<Option<String>>>,
        }
        #[async_trait]
        impl ClusterApi for StickyProbe {
            fn barred_backends(
                &self,
                _home: Option<&str>,
                _prompt_tokens: usize,
                _uncached_tokens: usize,
                _tp1_only: Option<&str>,
            ) -> Vec<String> {
                let home = self.router.sticky_home(&self.key);
                self.homes.lock().unwrap().push(home);
                Vec::new()
            }
        }
        let router = Router::builder(vec![
            make_spec("A", dead_port(), "studio1"),
            make_spec("B", dead_port(), "studio2"),
        ])
        .prober(StaticProber::new(&[("A", true), ("B", true)]))
        .build();
        let probe = Arc::new(StickyProbe {
            router: Arc::clone(&router),
            key: parse_request(QWEN_CHAT).0.expect("routing key"),
            homes: Mutex::new(Vec::new()),
        });
        let state = ProxyState::new(Arc::clone(&router)).with_cluster(probe.clone());
        let (addr, tx, handle) = spawn_test_server(Arc::new(state)).await;
        assert_eq!(post_chat(addr, QWEN_CHAT).await, 503);
        let homes = probe.homes.lock().unwrap().clone();
        assert!(
            homes.windows(2).any(|w| w[0].is_some() && w[1].is_none()),
            "claim on a dead backend must be reverted before the retry: {homes:?}"
        );
        assert_eq!(router.sticky_home(&probe.key), None);
        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[test]
    fn route_claim_guard_chain_keeps_earlier_claim_when_next_is_none() {
        let router = Router::builder(vec![make_spec("A", 11311, "s1"), make_spec("B", 11312, "s2")])
            .prober(StaticProber::new(&[("A", true), ("B", true)]))
            .build();
        let (picked, _, claim) = router.pick_route_for_request(
            Some("chain-k"),
            &HashSet::new(),
            false,
            None,
            &NoopCluster,
            &Vec::new,
            true,
        );
        assert!(picked.is_some());
        router.done(&picked.unwrap().name);
        let mut guard = RouteClaimGuard {
            router: Arc::clone(&router),
            key: Some("chain-k".to_string()),
            claim: None,
        };
        guard.chain(claim);
        guard.chain(None);
        drop(guard);
        assert_eq!(
            router.sticky_home("chain-k"),
            None,
            "chaining None must retain the earlier claim so drop reverts it"
        );
    }

    #[tokio::test]
    async fn post_done_client_close_commits_branch_and_keeps_sticky_home() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
            let _ = sock.write_all(head.as_bytes()).await;
            let ev = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n";
            let chunk = format!("{:x}\r\n", ev.len());
            let _ = sock.write_all(chunk.as_bytes()).await;
            let _ = sock.write_all(ev).await;
            let _ = sock.write_all(b"\r\n").await;
            // Hold final 0-byte chunk open past client close to reproduce E4 / state-4.
            tokio::time::sleep(Duration::from_millis(300)).await;
            let _ = sock.write_all(b"0\r\n\r\n").await;
        });

        let router = Router::builder(vec![make_spec("A", port, "studio1")])
            .prober(StaticProber::new(&[("A", true)]))
            .build();
        let (addr, tx, handle) = spawn_test_server(Arc::new(ProxyState::new(Arc::clone(&router)))).await;
        let body = br#"{"messages":[{"role":"user","content":"done-close-test"}],"stream":true}"#;
        let (key, _, _) = parse_request(body);
        let key = key.unwrap();

        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut received = Vec::new();
        let mut tmp = [0u8; 512];
        while !String::from_utf8_lossy(&received).contains("[DONE]") {
            let n = client.read(&mut tmp).await.unwrap();
            assert!(n > 0);
            received.extend_from_slice(&tmp[..n]);
        }
        drop(client); // close immediately after [DONE], before 0\r\n\r\n
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(
            router.sticky_home(&key).as_deref(),
            Some("A"),
            "closing after [DONE] must still commit sticky home"
        );
        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn zero_byte_client_gone_does_not_commit_sticky_home() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
            let _ = sock.write_all(head.as_bytes()).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            let _ = sock.write_all(b"0\r\n\r\n").await;
        });

        let router = Router::builder(vec![make_spec("A", port, "studio1")])
            .prober(StaticProber::new(&[("A", true)]))
            .build();
        let (addr, tx, handle) = spawn_test_server(Arc::new(ProxyState::new(Arc::clone(&router)))).await;
        let body = br#"{"messages":[{"role":"user","content":"zero-byte-close-test"}],"stream":true}"#;
        let (key, _, _) = parse_request(body);
        let key = key.unwrap();

        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut head = [0u8; 256];
        let n = client.read(&mut head).await.unwrap();
        assert!(String::from_utf8_lossy(&head[..n]).contains("200 OK"));
        drop(client); // hang up immediately after 200 headers, 0 body bytes
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(
            router.sticky_home(&key),
            None,
            "0-byte client disconnect must not commit sticky home"
        );
        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[test]
    fn remote_models_request_with_bogus_x_api_key_does_not_use_router_key() {
        let remote_ip: std::net::IpAddr = "10.0.0.9".parse().unwrap();
        let loopback: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let mut bogus_x = HeaderMap::new();
        bogus_x.insert("x-api-key", HeaderValue::from_static("bogus"));
        let mut bogus_bearer = HeaderMap::new();
        bogus_bearer.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer caller"));
        let mut valid_x = HeaderMap::new();
        valid_x.insert("x-api-key", HeaderValue::from_static("router-secret"));

        assert_eq!(
            authenticate_request(remote_ip, &bogus_x, Some("router-secret"), None),
            AuthPrincipal::Denied
        );
        assert_eq!(
            authenticate_request(remote_ip, &bogus_bearer, Some("router-secret"), None),
            AuthPrincipal::Denied
        );
        assert_eq!(
            authenticate_request(remote_ip, &valid_x, Some("router-secret"), None),
            AuthPrincipal::Superuser
        );
        assert_eq!(
            authenticate_request(loopback, &HeaderMap::new(), Some("router-secret"), None),
            AuthPrincipal::Superuser
        );
        assert_eq!(
            authenticate_request(remote_ip, &HeaderMap::new(), None, None),
            AuthPrincipal::Open
        );
    }

    #[tokio::test]
    async fn an_upstream_error_releases_the_generation_slot_before_the_key_request() {
        struct KeyProbe {
            router: Arc<Router>,
            held_at_key_release: Mutex<Vec<(u64, u64)>>,
        }
        #[async_trait]
        impl ClusterApi for KeyProbe {
            fn finish_key_request(&self, _key: &str) {
                let held = (
                    self.router.total_inflight(),
                    self.router.active_generations(),
                );
                self.held_at_key_release.lock().unwrap().push(held);
            }
        }
        let (port, _) = raw_stub(|_| String::new()).await;
        let router = Router::builder(vec![make_spec("A", port, "studio1")])
            .prober(StaticProber::new(&[("A", true)]))
            .build();
        let probe = Arc::new(KeyProbe {
            router: Arc::clone(&router),
            held_at_key_release: Mutex::new(Vec::new()),
        });
        let state = ProxyState::new(router).with_cluster(probe.clone());
        let (addr, tx, handle) = spawn_test_server(Arc::new(state)).await;
        assert_eq!(post_chat(addr, QWEN_CHAT).await, 502);
        assert_eq!(*probe.held_at_key_release.lock().unwrap(), vec![(0, 0)]);
        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn solver_auth_boundary_matrix_on_router_and_stats_json() {
        use http_body_util::BodyExt;

        struct SolverCluster {
            engine: Arc<crate::solver::SolverEngine>,
        }
        #[async_trait]
        impl ClusterApi for SolverCluster {
            fn cluster_stats(&self) -> Value {
                json!({
                    "enabled": true,
                    "mode": "tp1",
                    "solver": serde_json::to_value(self.engine.public_summary()).unwrap(),
                })
            }
            fn cluster_solver_detail(&self) -> Option<Value> {
                Some(serde_json::to_value(&*self.engine.snapshot()).unwrap())
            }
        }

        let engine = Arc::new(
            crate::solver::SolverEngine::new(crate::solver::SolverConfig {
                policy: crate::solver::SolverPolicy::Shadow,
                ..Default::default()
            })
            .unwrap(),
        );
        let router = Router::builder(vec![make_spec("S1", 11301, "studio1")])
            .api_key(Some("secret-key".to_string()))
            .prober(StaticProber::new(&[("S1", true)]))
            .build();
        let store = Arc::new(ClientKeyStore::from_static(vec![
            (
                "k_dash",
                "dash-user",
                "mlxr_dash_key",
                KeyRights {
                    inference: true,
                    dashboard: true,
                    models: vec![],
                },
            ),
            (
                "k_inf",
                "inf-only",
                "mlxr_inf_only",
                KeyRights {
                    inference: true,
                    dashboard: false,
                    models: vec![],
                },
            ),
        ]));
        let state = ProxyState::new(router)
            .with_cluster(Arc::new(SolverCluster { engine }))
            .with_client_keys(store);

        let remote_ip: IpAddr = "10.0.0.5".parse().unwrap();
        let loopback_ip: IpAddr = "127.0.0.1".parse().unwrap();
        let unauth_hdrs = HeaderMap::new();
        let mut auth_hdrs = HeaderMap::new();
        auth_hdrs.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer secret-key"),
        );
        let mut dash_hdrs = HeaderMap::new();
        dash_hdrs.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer mlxr_dash_key"),
        );
        let mut inf_hdrs = HeaderMap::new();
        inf_hdrs.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer mlxr_inf_only"),
        );

        let assert_public_only = |v: &Value, label: &str| {
            let obj = v.as_object().unwrap_or_else(|| panic!("{label}: solver must be object"));
            assert_eq!(obj.len(), 3, "{label}: expected strictly 3 keys, got {obj:?}");
            assert!(obj.contains_key("policy"), "{label}: missing policy");
            assert!(obj.contains_key("mode"), "{label}: missing mode");
            assert!(obj.contains_key("healthy"), "{label}: missing healthy");
            assert!(!obj.contains_key("model_count"), "{label}: leaked model_count");
            assert!(!obj.contains_key("obs_ingested"), "{label}: leaked obs_ingested");
            assert!(!obj.contains_key("buckets"), "{label}: leaked buckets");
        };
        let assert_full_detail = |v: &Value, label: &str| {
            let obj = v.as_object().unwrap_or_else(|| panic!("{label}: solver must be object"));
            assert!(obj.contains_key("policy"), "{label}: missing policy");
            assert!(obj.contains_key("mode"), "{label}: missing mode");
            assert!(obj.contains_key("healthy"), "{label}: missing healthy");
            assert!(obj.contains_key("model_count"), "{label}: missing model_count");
            assert!(obj.contains_key("obs_ingested"), "{label}: missing obs_ingested");
            assert!(obj.contains_key("buckets"), "{label}: missing buckets");
        };

        async fn get_solver(state: &ProxyState, path: &str, ip: IpAddr, hdrs: &HeaderMap) -> Value {
            let resp = handle_local_get(hdrs, path, "", ip, state)
                .await
                .expect("local GET route");
            assert_eq!(resp.status(), StatusCode::OK);
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            let val: Value = serde_json::from_slice(&bytes).unwrap();
            val["cluster"]["solver"].clone()
        }

        // Unauthenticated remote gets 401 on both /router.json and /stats.json; inference-only gets 403.
        assert_eq!(
            handle_local_get(&unauth_hdrs, "/router.json", "", remote_ip, &state)
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            handle_local_get(&unauth_hdrs, "/stats.json", "", remote_ip, &state)
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            handle_local_get(&inf_hdrs, "/stats.json", "", remote_ip, &state)
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            handle_local_get(&dash_hdrs, "/router.json", "", remote_ip, &state)
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );

        // /router.json exposes ONLY {policy, mode, healthy} to superusers.
        assert_public_only(
            &get_solver(&state, "/router.json", remote_ip, &auth_hdrs).await,
            "router.json valid remote key",
        );
        assert_public_only(
            &get_solver(&state, "/router.json", loopback_ip, &unauth_hdrs).await,
            "router.json loopback",
        );

        // /stats.json exposes public summary to dashboard-enabled client, full detail to superuser.
        assert_public_only(
            &get_solver(&state, "/stats.json", remote_ip, &dash_hdrs).await,
            "stats.json dashboard client",
        );
        assert_full_detail(
            &get_solver(&state, "/stats.json", remote_ip, &auth_hdrs).await,
            "stats.json valid remote key",
        );
        assert_full_detail(
            &get_solver(&state, "/stats.json", loopback_ip, &unauth_hdrs).await,
            "stats.json loopback",
        );
    }

    #[tokio::test]
    async fn client_keys_auth_scoping_and_remote_bypass_closed() {
        use http_body_util::BodyExt;

        let seen_auth: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_c = Arc::clone(&seen_auth);
        let (port, _stub) = raw_stub(move |req_str| {
            let auth_line = req_str
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                .unwrap_or("")
                .to_string();
            seen_c.lock().unwrap().push(auth_line);
            let body = r#"{"id":"cmpl-1","model":"qwen","choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":10,"completion_tokens":4}}"#;
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
        })
        .await;

        let dir = tempfile::TempDir::new().unwrap();
        let store = Arc::new(ClientKeyStore::from_file(dir.path().join("keys.json")).unwrap());
        let (k_inf, s_inf) = store
            .allocate(
                "friend-inf",
                KeyRights {
                    inference: true,
                    dashboard: false,
                    models: vec!["Qwen4".into()],
                },
            )
            .unwrap();
        let (k_dash, s_dash) = store
            .allocate(
                "friend-dash",
                KeyRights {
                    inference: true,
                    dashboard: true,
                    models: vec![],
                },
            )
            .unwrap();

        let stats = StatsStore::open(None, 0.15).unwrap();
        let router = Router::builder(vec![make_spec("S1", port, "studio1")])
            .api_key(Some("su-master-secret".to_string()))
            .prober(StaticProber::new(&[("S1", true)]))
            .build();
        let state = Arc::new(
            ProxyState::new(router)
                .with_client_keys(Arc::clone(&store))
                .with_stats_store(Arc::clone(&stats)),
        );

        let remote: IpAddr = "192.168.86.83".parse().unwrap();
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();

        let send_remote = |method: &str, path: &str, auth: Option<&str>, body: &str| {
            let st = Arc::clone(&state);
            let method = method.to_string();
            let path = path.to_string();
            let auth = auth.map(String::from);
            let body = body.to_string();
            async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let srv = tokio::spawn(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let io = TokioIo::new(stream);
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(
                            io,
                            service_fn(move |req| {
                                let st = Arc::clone(&st);
                                async move {
                                    Ok::<_, std::convert::Infallible>(
                                        handle_request(req, remote, st).await.unwrap(),
                                    )
                                }
                            }),
                        )
                        .await;
                });
                let mut client = TcpStream::connect(addr).await.unwrap();
                let auth_hdr = auth
                    .map(|a| format!("Authorization: Bearer {a}\r\n"))
                    .unwrap_or_default();
                let ct = if body.is_empty() {
                    ""
                } else {
                    "Content-Type: application/json\r\n"
                };
                let raw = format!(
                    "{method} {path} HTTP/1.1\r\nHost: studio1:11234\r\n{auth_hdr}{ct}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                client.write_all(raw.as_bytes()).await.unwrap();
                let mut resp = Vec::new();
                client.read_to_end(&mut resp).await.unwrap();
                let _ = srv.await;
                let text = String::from_utf8_lossy(&resp).to_string();
                let code: u16 = text
                    .lines()
                    .next()
                    .unwrap_or("")
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("0")
                    .parse()
                    .unwrap_or(0);
                let body_str = text.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
                (code, body_str)
            }
        };

        let qwen = std::str::from_utf8(QWEN_CHAT).unwrap();
        // 1) Unauthenticated remote /v1/chat/completions -> 401 (closes S1 loopback bypass!).
        let (code, _) = send_remote("POST", "/v1/chat/completions", None, qwen).await;
        assert_eq!(code, 401);
        assert!(seen_auth.lock().unwrap().is_empty(), "401 must never reach S1");

        // 2) Inference-only key succeeds on allowed model, swaps upstream key, blocked on disallowed model & dashboard.
        let (code, _) = send_remote("POST", "/v1/chat/completions", Some(&s_inf), qwen).await;
        assert_eq!(code, 200);
        assert_eq!(
            seen_auth.lock().unwrap().last().unwrap().to_ascii_lowercase(),
            "authorization: bearer su-master-secret"
        );
        let disallowed = r#"{"model":"deepseek-v4","messages":[{"role":"user","content":"hi"}]}"#;
        let (code, _) = send_remote("POST", "/v1/chat/completions", Some(&s_inf), disallowed).await;
        assert_eq!(code, 403);
        let (code, _) = send_remote("GET", "/requests.json", Some(&s_inf), "").await;
        assert_eq!(code, 403);
        let (code, _) = send_remote("GET", "/stats/history.json?window=7d", Some(&s_inf), "").await;
        assert_eq!(code, 403);

        // 3) Dashboard-enabled client key makes a request; sees ONLY its own request in /requests.json and /stats/history.json.
        let (code, _) = send_remote("POST", "/v1/chat/completions", Some(&s_dash), qwen).await;
        assert_eq!(code, 200);
        let (code, _) = send_remote("POST", "/v1/chat/completions", Some("su-master-secret"), qwen).await;
        assert_eq!(code, 200);

        let (code, body) = send_remote("GET", "/requests.json", Some(&s_dash), "").await;
        assert_eq!(code, 200);
        let feed_val: Value = serde_json::from_str(&body).unwrap();
        let recent = feed_val["recent"].as_array().unwrap();
        assert_eq!(recent.len(), 1, "client must see strictly its own 1 request");
        assert_eq!(recent[0]["api_key_id"], k_dash.id);
        assert_eq!(feed_val["direct"], json!({}));

        let (code, body) = send_remote(
            "GET",
            &format!("/stats/history.json?window=7d&api_key_id={}", k_inf.id),
            Some(&s_dash),
            "",
        )
        .await;
        assert_eq!(code, 200);
        let hist: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(hist["summary"]["requests"], 1, "client cannot override api_key_id filter");
        assert_eq!(hist["by_key"].as_array().unwrap().len(), 0);

        // Superuser sees all 3 requests + per-key breakdown, and can filter both /stats/history.json and /requests.json by key (including "su").
        let (code, body) = send_remote("GET", "/stats/history.json?window=7d", Some("su-master-secret"), "").await;
        assert_eq!(code, 200);
        let su_hist: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(su_hist["summary"]["requests"], 3);
        assert_eq!(su_hist["by_key"].as_array().unwrap().len(), 3);
        assert!(su_hist["filter_options"]["api_keys"].as_array().unwrap().len() >= 3);

        let (code, body) = send_remote("GET", "/stats/history.json?window=7d&api_key_id=su", Some("su-master-secret"), "").await;
        assert_eq!(code, 200);
        let su_only: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(su_only["summary"]["requests"], 1, "api_key_id=su must filter strictly to NULL/su rows");

        let (code, body) = send_remote("GET", &format!("/requests.json?limit=50&api_key_id={}", k_inf.id), Some("su-master-secret"), "").await;
        assert_eq!(code, 200);
        let req_by_inf: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(req_by_inf["recent"].as_array().unwrap().len(), 1);
        assert_eq!(req_by_inf["recent"][0]["api_key_id"], k_inf.id);

        let (code, body) = send_remote("GET", "/requests.json?limit=50&api_key_id=su", Some("su-master-secret"), "").await;
        assert_eq!(code, 200);
        let req_by_su: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(req_by_su["recent"].as_array().unwrap().len(), 1);
        assert!(req_by_su["recent"][0]["api_key_id"].is_null());

        // 4) Non-su key blocked from /admin/keys and /requests/cancel all:true; superuser can revoke and key immediately fails with 401.
        let (code, _) = send_remote("GET", "/admin/keys", Some(&s_dash), "").await;
        assert_eq!(code, 403);
        let (code, _) = send_remote("POST", "/requests/cancel", Some(&s_dash), r#"{"all":true}"#).await;
        assert_eq!(code, 403);
        let (code, _) = send_remote(
            "POST",
            &format!("/admin/keys/{}/revoke", k_inf.id),
            Some("su-master-secret"),
            "{}",
        )
        .await;
        assert_eq!(code, 200);
        let (code, _) = send_remote("POST", "/v1/chat/completions", Some(&s_inf), qwen).await;
        assert_eq!(code, 401);

        // Loopback /auth/me resolves as su with keys_enabled=true.
        let resp = handle_local_get(&HeaderMap::new(), "/auth/me", "", loopback, &state)
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let me: Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(me["role"], "su");
        assert_eq!(me["keys_enabled"], true);
    }

    #[test]
    fn completion_obs_filter_drops_invalid_and_subtracts_fetch_ms() {
        let ok_end = Finish {
            ttft_ms: Some(150.0),
            ..Finish::new(
                FinishKind::Relayed {
                    end: RelayEnd::Complete,
                    refused: false,
                },
                Some(200),
                Some("S1"),
            )
        };
        let trail_with_fetch = Trail {
            t0: 0.0,
            held_ms: 42,
            moved_from: Some("S2".into()),
            fetch: FetchNote::Imported { ms: 30.0 },
        };
        let trail_no_fetch = Trail {
            t0: 0.0,
            held_ms: 0,
            moved_from: None,
            fetch: FetchNote::None,
        };

        // ClientGone dropped
        let cg = Finish {
            ttft_ms: Some(150.0),
            ..Finish::client_gone("S1")
        };
        assert!(build_solver_completion_report(
            &Method::POST,
            100.0,
            &cg,
            &trail_no_fetch,
            Some((Some(512), Some(0), Some(10))),
            false,
            Some("m".into()),
        )
        .is_none());

        // HTTP error dropped
        let err_end = Finish {
            ttft_ms: Some(150.0),
            ..Finish::new(
                FinishKind::Relayed {
                    end: RelayEnd::Complete,
                    refused: false,
                },
                Some(500),
                Some("S1"),
            )
        };
        assert!(build_solver_completion_report(
            &Method::POST,
            100.0,
            &err_end,
            &trail_no_fetch,
            Some((Some(512), Some(0), Some(10))),
            false,
            Some("m".into()),
        )
        .is_none());

        // cached_tokens > prompt_tokens dropped via checked_sub
        assert!(build_solver_completion_report(
            &Method::POST,
            100.0,
            &ok_end,
            &trail_no_fetch,
            Some((Some(300), Some(301), Some(10))),
            false,
            Some("m".into()),
        )
        .is_none());

        // uncached_tokens < 256 dropped
        assert!(build_solver_completion_report(
            &Method::POST,
            100.0,
            &ok_end,
            &trail_no_fetch,
            Some((Some(500), Some(245), Some(10))),
            false,
            Some("m".into()),
        )
        .is_none());

        // Clean completion emits report with ttft_ms - fetch_ms = 120.0 ms
        let rep = build_solver_completion_report(
            &Method::POST,
            100.0,
            &ok_end,
            &trail_with_fetch,
            Some((Some(512), Some(128), Some(10))),
            false,
            Some("m".into()),
        )
        .expect("clean completion report");
        assert_eq!(rep.prompt_tokens, 512);
        assert_eq!(rep.cached_tokens, 128);
        assert!((rep.ttft_ms - rep.fetch_ms - 120.0).abs() < 1.0e-9);
        assert_eq!(rep.admission_hold_ms, 42.0);
    }

    #[tokio::test]
    async fn test_requests_cancel_route_auth_and_live_signals() {
        let sa = StubBackend::start("A", None).await;
        let router = Arc::new(
            Router::builder(vec![make_spec("A", sa.addr.port(), "studio1")])
                .api_key(Some("secret-key".into()))
                .build(),
        );
        let feed = Arc::new(RequestFeed::new(16));
        let rx1 = feed.register_cancel("rid-1");
        feed.begin("rid-1", json!({"id": "rid-1"}));
        let rx2 = feed.register_cancel("rid-2");
        feed.begin("rid-2", json!({"id": "rid-2"}));
        let rx3 = feed.register_cancel("rid-3");
        feed.begin("rid-3", json!({"id": "rid-3"}));

        let mut ps = ProxyState::new(Arc::clone(&router));
        ps.feed = Arc::clone(&feed) as Arc<dyn FeedApi>;
        let ps = Arc::new(ps);

        // Unauthorized remote IP without API key is denied by feed_allowed; authorized header is allowed.
        assert!(!feed_allowed(
            "10.0.0.9".parse().unwrap(),
            &HeaderMap::new(),
            ps.router.api_key()
        ));
        let mut auth_hdrs = HeaderMap::new();
        auth_hdrs.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer secret-key"),
        );
        assert!(feed_allowed(
            "10.0.0.9".parse().unwrap(),
            &auth_hdrs,
            ps.router.api_key()
        ));

        let (addr, tx, handle) = spawn_test_server(ps).await;

        let auth = &[
            ("Authorization", "Bearer secret-key"),
            ("Content-Type", "application/json"),
        ];
        let (st, _, _) = http_send(addr, "POST", "/requests/cancel", auth, Some(br#"{}"#))
            .await
            .unwrap();
        assert_eq!(st, 400);

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/requests/cancel",
            auth,
            Some(br#"{"all":true,"id":"rid-1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 400);

        let (st, _, _) = http_send(
            addr,
            "POST",
            "/requests/cancel",
            auth,
            Some(br#"{"id":"missing"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 404);

        let (st, _, body) = http_send(
            addr,
            "POST",
            "/requests/cancel",
            auth,
            Some(br#"{"id":"rid-1"}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["cancelled"], 1);
        assert!(*rx1.borrow());
        assert!(!*rx2.borrow());

        feed.end("rid-1");
        let (st, _, body) = http_send(
            addr,
            "POST",
            "/requests/cancel",
            auth,
            Some(br#"{"all":true}"#),
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["cancelled"], 2);
        assert!(*rx2.borrow());
        assert!(*rx3.borrow());

        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn polled_routes_answer_304_to_a_matching_etag_and_200_otherwise() {
        let router = Router::builder(vec![make_spec("A", 1, "studio1")]).build();
        let state = Arc::new(
            ProxyState::new(router)
                .with_sampler(Arc::new(FakeSampler))
                .with_display(Arc::new(FakeDisplay::new(None))),
        );
        let (addr, tx, handle) = spawn_test_server(state).await;

        for path in ["/backends.json", "/display/state.json", "/stats.json"] {
            let (st, hdrs, full) = http_send(addr, "GET", path, &[], None).await.unwrap();
            assert_eq!(st, 200, "{path}");
            let etag = hdrs["etag"].to_str().unwrap().to_string();
            assert!(etag.starts_with("W/\""), "{path}: {etag}");

            let (st, _, _) =
                http_send(addr, "GET", path, &[("If-None-Match", "W/\"0-0\"")], None)
                    .await
                    .unwrap();
            assert_eq!(st, 200, "{path}");
            // `/stats.json` carries an uptime, so only its mismatch half is deterministic.
            if path == "/stats.json" {
                continue;
            }
            let strong = etag.trim_start_matches("W/").to_string();
            for offered in [etag.clone(), format!("\"other\", {strong}")] {
                let (st, hdrs, body) =
                    http_send(addr, "GET", path, &[("If-None-Match", offered.as_str())], None)
                        .await
                        .unwrap();
                assert_eq!(st, 304, "{path} {offered}");
                assert!(body.is_empty(), "{path}");
                assert_eq!(hdrs["etag"], etag.as_str());
            }
            assert!(!full.is_empty());
        }

        // `/requests.json` stamps `now` into every body; the tag still tracks the bytes.
        let (st, hdrs, _) = http_send(addr, "GET", "/requests.json", &[], None).await.unwrap();
        assert_eq!(st, 200);
        assert!(hdrs.contains_key("etag"));
        let (st, _, body) =
            http_send(addr, "GET", "/requests.json", &[("If-None-Match", "*")], None)
                .await
                .unwrap();
        assert_eq!((st, body.len()), (304, 0));

        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[test]
    fn if_none_match_reads_quoted_entity_tags() {
        let etag = "W/\"abc-3\"";
        let matches = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::IF_NONE_MATCH, HeaderValue::from_str(value).unwrap());
            if_none_match(&headers, etag)
        };
        for value in [
            "*",
            " * ",
            "\"abc-3\"",
            "W/\"abc-3\"",
            "\"a,b\", W/\"abc-3\"",
            " ,\"x\" ,\t\"abc-3\" ",
        ] {
            assert!(matches(value), "{value}");
        }
        for value in [
            "a, *, b",
            "\"x\", *",
            "W/W/\"abc-3\"",
            "abc-3",
            "\"x,\"abc-3\"",
            "\"abc-3",
            "\"abc-3\"junk",
            "",
        ] {
            assert!(!matches(value), "{value}");
        }
    }

    #[tokio::test]
    async fn time_stamped_polled_routes_answer_304_to_their_own_etag() {
        let router = Router::builder(vec![make_spec("A", 1, "studio1")]).build();
        let state = ProxyState::new(router);
        let ip = IpAddr::from([127, 0, 0, 1]);
        for path in ["/stats.json", "/requests.json"] {
            let get = |headers: HeaderMap| {
                let state = &state;
                async move {
                    handle_local_get(&headers, path, "", ip, state)
                        .await
                        .expect("local GET route")
                }
            };
            // Both bodies carry a clock, so poll until two reads land on the same tick.
            let mut matched = None;
            for _ in 0..1000 {
                let etag = get(HeaderMap::new()).await.headers()[header::ETAG].clone();
                let mut headers = HeaderMap::new();
                headers.insert(header::IF_NONE_MATCH, etag.clone());
                let resp = get(headers).await;
                if resp.status() == StatusCode::NOT_MODIFIED {
                    assert_eq!(resp.headers()[header::ETAG], etag, "{path}");
                    matched = Some(resp);
                    break;
                }
            }
            let resp = matched.unwrap_or_else(|| panic!("{path}: never answered 304"));
            assert_eq!(resp.headers()[header::VARY], "authorization, x-api-key");
            assert_eq!(resp.headers()[header::CACHE_CONTROL], "private, no-cache");
            assert!(resp.into_body().collect().await.unwrap().to_bytes().is_empty());
        }
    }

    struct FakeSleepCluster {
        sleeping: Mutex<Vec<String>>,
        wake_calls: Mutex<Vec<Option<String>>>,
    }

    #[async_trait]
    impl ClusterApi for FakeSleepCluster {
        fn sleeping_backends(&self) -> Vec<String> { self.sleeping.lock().unwrap().clone() }
        fn wake_for_request(&self, target: Option<&str>) {
            self.wake_calls.lock().unwrap().push(target.map(str::to_string));
        }
        async fn control_sleep(&self, action: &str, target: Option<&str>, _: bool) -> Result<Value, (u16, String)> {
            let mut s = self.sleeping.lock().unwrap();
            match action {
                "status" => Ok(json!({"enabled": true, "sleeping": *s})),
                "sleep" => {
                    let t = target.unwrap_or("S2").to_string();
                    if !s.contains(&t) { s.push(t); }
                    Ok(json!({"enabled": true, "sleeping": *s}))
                }
                "wake" => {
                    if let Some(t) = target { s.retain(|x| x != t); } else { s.clear(); }
                    Ok(json!({"enabled": true, "sleeping": *s}))
                }
                other => Err((400, format!("unsupported action {other}"))),
            }
        }
    }

    #[tokio::test]
    async fn cluster_sleep_endpoint_and_routing_bar_and_wake() {
        let (b1, b2) = (StubBackend::start("S1", None).await, StubBackend::start("S2", None).await);
        let specs = vec![make_spec("S1", b1.addr.port(), "studio1"), make_spec("S2", b2.addr.port(), "studio2")];
        let cluster = Arc::new(FakeSleepCluster {
            sleeping: Mutex::new(vec!["S2".into()]), wake_calls: Mutex::new(Vec::new()),
        });
        let state = Arc::new(ProxyState::new(Router::builder(specs).build()).with_cluster(Arc::clone(&cluster) as Arc<dyn ClusterApi>));
        let (addr, tx, handle) = spawn_test_server(state).await;
        let json_hdr = [("Content-Type", "application/json")];

        let (st, hdrs, _) = http_send(addr, "GET", "/cluster/sleep", &[], None).await.unwrap();
        assert_eq!((st, hdrs.get("allow").and_then(|v| v.to_str().ok())), (405, Some("POST")));

        let (st, _, body) = http_send(addr, "POST", "/cluster/sleep", &json_hdr, Some(br#"{"action":"status"}"#)).await.unwrap();
        assert_eq!((st, serde_json::from_slice::<Value>(&body).unwrap()["sleeping"].clone()), (200, json!(["S2"])));

        let (st, _, _) = http_send(addr, "POST", "/cluster/sleep", &json_hdr, Some(br#"{"action":"wake","node":""}"#)).await.unwrap();
        assert_eq!(st, 400);

        let chat = br#"{"model":"test","messages":[{"role":"user","content":"hi"}]}"#;
        for _ in 0..4 {
            assert_eq!(http_send(addr, "POST", "/v1/chat/completions", &json_hdr, Some(chat)).await.unwrap().0, 200);
        }
        assert_eq!((b1.seen_paths.lock().unwrap().len(), b2.seen_paths.lock().unwrap().len(), cluster.wake_calls.lock().unwrap().len()), (4, 0, 4));

        let pin_s2 = [("Content-Type", "application/json"), (PIN_GROUP_HEADER, "S2")];
        assert_eq!(http_send(addr, "POST", "/v1/chat/completions", &pin_s2, Some(chat)).await.unwrap().0, 503);
        assert_eq!(cluster.wake_calls.lock().unwrap().last().cloned(), Some(Some("S2".into())));

        assert_eq!(http_send(addr, "POST", "/cluster/sleep", &json_hdr, Some(br#"{"action":"wake","node":"S2","wait":true}"#)).await.unwrap().0, 200);
        assert!(cluster.sleeping_backends().is_empty());

        assert_eq!(http_send(addr, "POST", "/v1/chat/completions", &pin_s2, Some(chat)).await.unwrap().0, 200);
        assert_eq!(b2.seen_paths.lock().unwrap().len(), 1);

        let _ = (tx.send(true), handle.await, b1.shutdown_tx.send(true), b2.shutdown_tx.send(true));
    }

    #[tokio::test]
    async fn streaming_keepalives_delay_ttfb_and_progress_transitions_long_prefill_to_decoding() {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = listener.local_addr().unwrap();
        let (prefill_tx, mut prefill_rx) = tokio::sync::mpsc::channel::<()>(1);
        let (decode_tx, mut decode_rx) = tokio::sync::mpsc::channel::<()>(1);
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let release_rx_srv = release_rx.clone();
        let srv = tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let mut buf = vec![0u8; 65_536];
            let _ = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await;
            let _ = sock
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
                )
                .await;
            // Leading SSE keepalive comment + Anthropic ping event must NOT trigger ttfb_ms or decoding.
            let ping = b": keepalive\n\nevent: ping\ndata: {\"type\":\"ping\"}\n\n";
            let c1 = format!("{:x}\r\n", ping.len());
            let _ = sock.write_all(c1.as_bytes()).await;
            let _ = sock.write_all(ping).await;
            let _ = sock.write_all(b"\r\n").await;
            let _ = sock.flush().await;
            let _ = prefill_tx.try_send(());
            tokio::time::sleep(Duration::from_millis(60)).await;

            // Emit real token delta -> triggers both ttfb_ms and mark_decoding().
            let tok = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n";
            let c2 = format!("{:x}\r\n", tok.len());
            let _ = sock.write_all(c2.as_bytes()).await;
            let _ = sock.write_all(tok).await;
            let _ = sock.write_all(b"\r\n").await;
            let _ = sock.flush().await;
            let _ = decode_tx.try_send(());

            let mut rel = release_rx_srv;
            while !*rel.borrow() {
                if rel.changed().await.is_err() {
                    break;
                }
            }
            let done = b"data: [DONE]\n\n";
            let c3 = format!("{:x}\r\n", done.len());
            let _ = sock.write_all(c3.as_bytes()).await;
            let _ = sock.write_all(done).await;
            let _ = sock.write_all(b"\r\n0\r\n\r\n").await;
        });

        let router = Router::builder(vec![make_spec("A", backend_addr.port(), "studio1")])
            .prober(StaticProber::new(&[("A", true)]))
            .build();
        let state = Arc::new(ProxyState::new(Arc::clone(&router)));
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        let long_prompt = "a ".repeat(12_000);
        let body = serde_json::json!({
            "stream": true,
            "messages": [{"role": "user", "content": long_prompt}]
        })
        .to_string()
        .into_bytes();
        let req_task = tokio::spawn(async move {
            http_send(addr, "POST", "/v1/chat/completions", &[], Some(&body))
                .await
                .unwrap()
        });

        prefill_rx.recv().await.expect("keepalive sent");
        tokio::time::sleep(Duration::from_millis(15)).await;
        {
            let (_, prefilling_long, decoding) = router.backend_phase_counts("A");
            assert_eq!(prefilling_long, 1, "keepalive must leave request in prefilling_long");
            assert_eq!(decoding, 0, "keepalive must not promote request to decoding");
        }

        decode_rx.recv().await.expect("first token sent");
        let mut promoted = false;
        for _ in 0..40 {
            let (_, prefilling_long, decoding) = router.backend_phase_counts("A");
            if decoding == 1 && prefilling_long == 0 {
                promoted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(promoted, "first real token must transition prefilling_long -> decoding");

        let _ = release_tx.send(true);
        let (st, _, _) = req_task.await.unwrap();
        assert_eq!(st, 200);
        assert_eq!(router.backend_phase_counts("A"), (0, 0, 0));

        let (_, _, rec_raw) = http_send(addr, "GET", "/requests.json?limit=5", &[], None)
            .await
            .unwrap();
        let rec_json: Value = serde_json::from_slice(&rec_raw).unwrap();
        let ttfb = rec_json["recent"][0]["ttfb_ms"].as_f64().expect("ttfb_ms");
        assert!(
            ttfb >= 50.0,
            "ttfb_ms ({ttfb}) must wait past 60ms keepalive delay until first real SSE event"
        );

        let _ = tx.send(true);
        let _ = handle.await;
        let _ = srv.await;
    }

    #[tokio::test]
    async fn low_priority_requests_yield_to_normal_and_strip_priority_header() {
        let saw_priority_header = Arc::new(AtomicBool::new(false));
        let dispatch_order = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let (normal_entered_tx, mut normal_entered_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (release_normal_tx, release_normal_rx) = watch::channel(false);

        let saw_hdr = Arc::clone(&saw_priority_header);
        let order = Arc::clone(&dispatch_order);
        let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_port = backend_listener.local_addr().unwrap().port();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = backend_listener.accept().await else {
                    break;
                };
                let saw_hdr = Arc::clone(&saw_hdr);
                let order = Arc::clone(&order);
                let entered = normal_entered_tx.clone();
                let rel = release_normal_rx.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let saw_hdr = Arc::clone(&saw_hdr);
                        let order = Arc::clone(&order);
                        let entered = entered.clone();
                        let mut rel = rel.clone();
                        async move {
                            if req.headers().contains_key("x-priority") {
                                saw_hdr.store(true, Ordering::SeqCst);
                            }
                            let bytes = req.into_body().collect().await.unwrap().to_bytes();
                            let v: Value = serde_json::from_slice(&bytes).unwrap_or_default();
                            let tag = v["messages"][0]["content"]
                                .as_str()
                                .unwrap_or("unknown")
                                .to_string();
                            order.lock().unwrap().push(tag.clone());
                            if tag == "normal" {
                                let _ = entered.send(());
                                while !*rel.borrow() {
                                    if rel.changed().await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(header::CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from(
                                        r#"{"choices":[{"message":{"content":"ok"}}]}"#,
                                    )))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let router = Router::builder(vec![make_spec("A", backend_port, "studio1")])
            .prober(StaticProber::new(&[("A", true)]))
            .build();
        struct FakeLoadDisplay;
        impl DisplayApi for FakeLoadDisplay {
            fn layouts(&self) -> Vec<&'static str> { vec!["rows"] }
            fn state(&self, _private: bool) -> Value { json!({}) }
            fn frame_rgb(&self, _layout: Option<&str>) -> Result<Vec<u8>, String> { Ok(vec![]) }
            fn frame_png(&self, _layout: Option<&str>) -> Result<Vec<u8>, String> { Ok(vec![]) }
            fn select(&self, _layout: &str) -> Result<Value, String> { Ok(json!({})) }
            fn set_mirror(&self, _enabled: bool) -> Value { json!({}) }
            fn ingest(&self, _payload: &Value) -> Result<(), String> { Ok(()) }
            fn ingest_key(&self) -> Option<String> { None }
            fn load_5m_summary(&self) -> Option<Value> {
                Some(json!({"window_s": 300, "load_ratio": 0.42, "gpu_5m_pct": 42.0}))
            }
        }
        let state = Arc::new(
            ProxyState::new(Arc::clone(&router)).with_display(Arc::new(FakeLoadDisplay)),
        );
        for _ in 0..3 {
            assert!(router.acquire_inflight("A"));
        }
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        let normal_body = json!({"model": "m", "messages": [{"role": "user", "content": "normal"}]})
            .to_string()
            .into_bytes();
        let low_body = json!({"model": "m", "messages": [{"role": "user", "content": "low"}]})
            .to_string()
            .into_bytes();

        let t_norm = tokio::spawn(async move {
            http_send(addr, "POST", "/v1/chat/completions", &[], Some(&normal_body))
                .await
                .unwrap()
        });
        normal_entered_rx.recv().await.expect("normal entered backend");

        let t_low = tokio::spawn(async move {
            http_send(
                addr,
                "POST",
                "/v1/chat/completions",
                &[("X-Priority", "low")],
                Some(&low_body),
            )
            .await
            .unwrap()
        });

        // Wait until the low-priority request is visibly waiting in PriorityGate
        let mut saw_waiter = false;
        for _ in 0..40 {
            let (_, _, stats_raw) = http_send(addr, "GET", "/stats.json", &[], None)
                .await
                .unwrap();
            let stats_json: Value = serde_json::from_slice(&stats_raw).unwrap();
            assert_eq!(stats_json["load_5m"]["load_ratio"], 0.42);
            if stats_json["priority"]["low_waiters"].as_u64() == Some(1)
                && stats_json["priority"]["normal_inflight"].as_u64() == Some(1)
            {
                saw_waiter = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(saw_waiter, "low-priority request must yield while normal is active");
        assert_eq!(
            *dispatch_order.lock().unwrap(),
            vec!["normal".to_string()],
            "low-priority request must not dispatch to backend while normal is active"
        );

        let _ = release_normal_tx.send(true);
        assert_eq!(t_norm.await.unwrap().0, 200);
        assert_eq!(t_low.await.unwrap().0, 200);
        assert_eq!(
            *dispatch_order.lock().unwrap(),
            vec!["normal".to_string(), "low".to_string()]
        );
        assert!(
            !saw_priority_header.load(Ordering::SeqCst),
            "X-Priority header must be stripped before forwarding upstream"
        );

        // /router.json also exposes load_5m
        let (st, _, router_raw) = http_send(addr, "GET", "/router.json", &[], None)
            .await
            .unwrap();
        assert_eq!(st, 200);
        let router_json: Value = serde_json::from_slice(&router_raw).unwrap();
        assert_eq!(router_json["load_5m"]["load_ratio"], 0.42);

        let _ = tx.send(true);
        let _ = handle.await;
        srv.abort();
    }

    #[tokio::test]
    async fn low_priority_yields_to_normal_after_recovery_release() {
        use crate::cluster::admission::{AdmissionQueue, ReqKind};

        let dispatch_order = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let (normal_entered_tx, mut normal_entered_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (release_normal_tx, release_normal_rx) = watch::channel(false);

        let order = Arc::clone(&dispatch_order);
        let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_port = backend_listener.local_addr().unwrap().port();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = backend_listener.accept().await else {
                    break;
                };
                let order = Arc::clone(&order);
                let entered = normal_entered_tx.clone();
                let rel = release_normal_rx.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let order = Arc::clone(&order);
                        let entered = entered.clone();
                        let mut rel = rel.clone();
                        async move {
                            let bytes = req.into_body().collect().await.unwrap().to_bytes();
                            let v: Value = serde_json::from_slice(&bytes).unwrap_or_default();
                            let tag = v["messages"][0]["content"]
                                .as_str()
                                .unwrap_or("unknown")
                                .to_string();
                            order.lock().unwrap().push(tag.clone());
                            if tag == "normal" {
                                let _ = entered.send(());
                                while !*rel.borrow() {
                                    if rel.changed().await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(header::CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from(
                                        r#"{"choices":[{"message":{"content":"ok"}}]}"#,
                                    )))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        struct RecoveryCluster {
            queue: Arc<AdmissionQueue>,
            down: Arc<AtomicBool>,
        }
        #[async_trait]
        impl ClusterApi for RecoveryCluster {
            fn should_hold_recovery(&self) -> bool { self.down.load(Ordering::Acquire) }
            fn barred_backends(&self, _: Option<&str>, _: usize, _: usize, _: Option<&str>) -> Vec<String> {
                if self.down.load(Ordering::Acquire) { vec!["A".to_string()] } else { Vec::new() }
            }
            async fn wait_recovery(&self, cancel_rx: Option<oneshot::Receiver<()>>) -> Result<u64, String> {
                self.queue.wait_with_prompt(ReqKind::Recovery, None, cancel_rx).await
            }
        }

        let queue = Arc::new(AdmissionQueue::new(1.0, 2.0, 10.0, 16).unwrap());
        let down = Arc::new(AtomicBool::new(true));
        let cluster = Arc::new(RecoveryCluster {
            queue: Arc::clone(&queue),
            down: Arc::clone(&down),
        });
        let router = Router::builder(vec![make_spec("A", backend_port, "studio1")])
            .prober(StaticProber::new(&[("A", true)]))
            .build();
        let state = Arc::new(ProxyState::new(Arc::clone(&router)).with_cluster(cluster));
        for _ in 0..4 {
            assert!(router.acquire_inflight("A"));
        }
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        let low_body = json!({"model": "m", "messages": [{"role": "user", "content": "low"}]})
            .to_string()
            .into_bytes();
        let normal_body = json!({"model": "m", "messages": [{"role": "user", "content": "normal"}]})
            .to_string()
            .into_bytes();

        // Queue Low first while backend A is barred, then queue Normal second.
        let t_low = tokio::spawn(async move {
            http_send(
                addr,
                "POST",
                "/v1/chat/completions",
                &[("X-Priority", "low")],
                Some(&low_body),
            )
            .await
            .unwrap()
        });
        for _ in 0..40 {
            if queue.recovery_waiter_count() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(queue.recovery_waiter_count(), 1);

        let t_norm = tokio::spawn(async move {
            http_send(addr, "POST", "/v1/chat/completions", &[], Some(&normal_body))
                .await
                .unwrap()
        });
        for _ in 0..40 {
            if queue.recovery_waiter_count() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(queue.recovery_waiter_count(), 2);

        // Open backend A and release recovery: Normal must dispatch while Low yields in PriorityGate.
        down.store(false, Ordering::Release);
        queue.release_recovery();
        normal_entered_rx.recv().await.expect("normal dispatched after recovery");

        let mut low_yielding = false;
        for _ in 0..40 {
            let (_, _, stats_raw) = http_send(addr, "GET", "/stats.json", &[], None)
                .await
                .unwrap();
            let stats_json: Value = serde_json::from_slice(&stats_raw).unwrap();
            if stats_json["priority"]["normal_inflight"].as_u64() == Some(1)
                && stats_json["priority"]["low_waiters"].as_u64() == Some(1)
            {
                low_yielding = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(low_yielding, "low-priority request must re-yield after recovery release");
        assert_eq!(
            *dispatch_order.lock().unwrap(),
            vec!["normal".to_string()],
            "only normal may dispatch while normal holds the backend"
        );

        let _ = release_normal_tx.send(true);
        assert_eq!(t_norm.await.unwrap().0, 200);
        assert_eq!(t_low.await.unwrap().0, 200);
        assert_eq!(
            *dispatch_order.lock().unwrap(),
            vec!["normal".to_string(), "low".to_string()]
        );

        let _ = tx.send(true);
        let _ = handle.await;
        srv.abort();
    }

    #[tokio::test]
    async fn cache_anomaly_triggers_on_repeat_zero_hits_and_clears_on_hit() {
        let cached_reply = Arc::new(AtomicU64::new(0));
        let cached_reply_srv = Arc::clone(&cached_reply);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = listener.local_addr().unwrap();
        let (b_tx, mut b_rx) = watch::channel(false);
        let srv = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = b_rx.changed() => break,
                    acc = listener.accept() => {
                        let Ok((mut sock, _)) = acc else { break; };
                        let cached = cached_reply_srv.load(Ordering::Relaxed);
                        tokio::spawn(async move {
                            use tokio::io::{AsyncReadExt, AsyncWriteExt};
                            let mut buf = vec![0u8; 16384];
                            let _ = sock.read(&mut buf).await;
                            let payload = json!({
                                "id": "chatcmpl-test",
                                "object": "chat.completion",
                                "model": "ds41",
                                "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
                                "usage": {
                                    "prompt_tokens": 8192,
                                    "completion_tokens": 4,
                                    "prompt_tokens_details": {"cached_tokens": cached}
                                }
                            }).to_string();
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                payload.len(),
                                payload
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                        });
                    }
                }
            }
        });

        let router = Router::builder(vec![make_spec("S1", backend_addr.port(), "studio1")])
            .prober(StaticProber::new(&[("S1", true)]))
            .build();
        let state = Arc::new(ProxyState::new(Arc::clone(&router)));
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        let hdrs = [
            ("Content-Type", "application/json"),
            (SESSION_KEY_HEADER, "sess-cache-test"),
        ];
        let chat = br#"{"model":"ds41","messages":[{"role":"user","content":"hello"}]}"#;

        // Cold seed + 2 repeat misses stay below threshold (3).
        for _ in 0..3 {
            assert_eq!(
                http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
                    .await
                    .unwrap()
                    .0,
                200
            );
        }
        let (st, _, raw) = http_send(addr, "GET", "/stats.json", &[], None).await.unwrap();
        assert_eq!(st, 200);
        let stats: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(stats["cache_anomaly"]["active"], json!(false));

        let (hst, _, hraw) = http_send(addr, "GET", "/health", &[], None).await.unwrap();
        assert_eq!(hst, 200);
        let health: Value = serde_json::from_slice(&hraw).unwrap();
        assert!(health.get("cache_anomaly").is_none());

        assert_eq!(
            http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
                .await
                .unwrap()
                .0,
            200
        );
        let (_, _, raw) = http_send(addr, "GET", "/stats.json", &[], None).await.unwrap();
        let stats: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(stats["cache_anomaly"]["active"], json!(true));
        assert_eq!(
            stats["cache_anomaly"]["groups"]["S1"]["consecutive_misses"],
            json!(3)
        );
        let (hst, _, hraw) = http_send(addr, "GET", "/health", &[], None).await.unwrap();
        assert_eq!(hst, 200);
        let health: Value = serde_json::from_slice(&hraw).unwrap();
        assert_eq!(health["cache_anomaly"], json!(true));
        assert_eq!(health["cache_anomaly_groups"], json!(["S1"]));

        cached_reply.store(8000, Ordering::Relaxed);
        assert_eq!(
            http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
                .await
                .unwrap()
                .0,
            200
        );
        let (_, _, raw) = http_send(addr, "GET", "/stats.json", &[], None).await.unwrap();
        let stats: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(stats["cache_anomaly"]["active"], json!(false));
        let (_, _, hraw) = http_send(addr, "GET", "/health", &[], None).await.unwrap();
        let health: Value = serde_json::from_slice(&hraw).unwrap();
        assert!(health.get("cache_anomaly").is_none());

        // Non-generation POST (/v1/embeddings — carrying messages so only GENERATION_PATHS blocks
        // it) and unrelated conversations sharing `user`, Anthropic top-level `system`, or
        // distinct image_url blocks must never trigger an anomaly.
        cached_reply.store(0, Ordering::Relaxed);
        let embed = br#"{"model":"embed","messages":[{"role":"user","content":"embed guard"}]}"#;
        for _ in 0..5 {
            assert_eq!(
                http_send(addr, "POST", "/v1/embeddings", &hdrs, Some(embed))
                    .await
                    .unwrap()
                    .0,
                200
            );
        }
        let user_hdrs = [("Content-Type", "application/json")];
        for i in 0..5 {
            let body = json!({
                "model": "ds41",
                "user": "shared-account",
                "system": format!("distinct doc {i}"),
                "messages": [{"role": "user", "content": [
                    {"type": "image_url", "image_url": {"url": format!("data:img-{i}")}},
                    {"type": "text", "text": "Describe."}
                ]}]
            })
            .to_string();
            assert_eq!(
                http_send(
                    addr,
                    "POST",
                    "/v1/chat/completions",
                    &user_hdrs,
                    Some(body.as_bytes()),
                )
                .await
                .unwrap()
                .0,
                200
            );
        }
        let (_, _, raw) = http_send(addr, "GET", "/stats.json", &[], None).await.unwrap();
        let stats: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(stats["cache_anomaly"]["active"], json!(false));

        // /v1/responses with explicit X-Session-Key MUST trigger on repeat 0% hits.
        let resp_hdrs = [
            ("Content-Type", "application/json"),
            (SESSION_KEY_HEADER, "codex-resp-1"),
        ];
        let resp_body = br#"{"model":"ds41","input":"analyze repo"}"#;
        for _ in 0..4 {
            assert_eq!(
                http_send(addr, "POST", "/v1/responses", &resp_hdrs, Some(resp_body))
                    .await
                    .unwrap()
                    .0,
                200
            );
        }
        let (_, _, hraw) = http_send(addr, "GET", "/health", &[], None).await.unwrap();
        let health: Value = serde_json::from_slice(&hraw).unwrap();
        assert_eq!(health["cache_anomaly"], json!(true));
        assert_eq!(health["cache_anomaly_groups"], json!(["S1"]));

        let _ = (tx.send(true), b_tx.send(true), handle.await, srv.await);
    }

    #[tokio::test]
    async fn cache_anomaly_ignores_omitted_cached_tokens_usage() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = listener.local_addr().unwrap();
        let (b_tx, mut b_rx) = watch::channel(false);
        let srv = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = b_rx.changed() => break,
                    acc = listener.accept() => {
                        let Ok((mut sock, _)) = acc else { break; };
                        tokio::spawn(async move {
                            use tokio::io::{AsyncReadExt, AsyncWriteExt};
                            let mut buf = vec![0u8; 16384];
                            let _ = sock.read(&mut buf).await;
                            let payload = json!({
                                "id": "chatcmpl-no-details",
                                "object": "chat.completion",
                                "model": "sidecar",
                                "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
                                "usage": {"prompt_tokens": 8192, "completion_tokens": 4}
                            })
                            .to_string();
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                payload.len(),
                                payload
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                        });
                    }
                }
            }
        });

        let router = Router::builder(vec![make_spec("S1", backend_addr.port(), "studio1")])
            .prober(StaticProber::new(&[("S1", true)]))
            .build();
        let state = Arc::new(ProxyState::new(Arc::clone(&router)));
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        let hdrs = [
            ("Content-Type", "application/json"),
            (SESSION_KEY_HEADER, "sess-no-details"),
        ];
        let chat = br#"{"model":"sidecar","messages":[{"role":"user","content":"hello"}]}"#;
        for _ in 0..5 {
            assert_eq!(
                http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
                    .await
                    .unwrap()
                    .0,
                200
            );
        }
        let (_, _, raw) = http_send(addr, "GET", "/stats.json", &[], None).await.unwrap();
        let stats: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(stats["cache_anomaly"]["active"], json!(false));

        let _ = (tx.send(true), b_tx.send(true), handle.await, srv.await);
    }

    #[tokio::test]
    async fn voluntary_spill_aborts_to_warm_home_when_peer_fetch_fails_and_commits_on_import() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};

        async fn spawn_counting_backend(
            hits: Arc<AtomicUsize>,
        ) -> (std::net::SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, mut rx) = watch::channel(false);
            let h = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = rx.changed() => break,
                        acc = listener.accept() => {
                            let Ok((mut sock, _)) = acc else { break; };
                            let hits = Arc::clone(&hits);
                            tokio::spawn(async move {
                                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                                let mut buf = vec![0u8; 16384];
                                let _ = sock.read(&mut buf).await;
                                hits.fetch_add(1, Ordering::SeqCst);
                                let payload = json!({
                                    "id": "chatcmpl-spill",
                                    "object": "chat.completion",
                                    "model": "ds41",
                                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
                                    "usage": {"prompt_tokens": 4096, "completion_tokens": 4, "prompt_tokens_details": {"cached_tokens": 4000}}
                                })
                                .to_string();
                                let resp = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                    payload.len(),
                                    payload
                                );
                                let _ = sock.write_all(resp.as_bytes()).await;
                            });
                        }
                    }
                }
            });
            (addr, tx, h)
        }

        struct SpillTestCluster {
            fetch_ok: AtomicBool,
            s1_admits: AtomicBool,
            fetch_calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl ClusterApi for SpillTestCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
            fn admits(&self, name: &str) -> bool {
                if name == "S1" {
                    self.s1_admits.load(Ordering::SeqCst)
                } else {
                    true
                }
            }
            async fn peer_fetch(
                &self,
                _key: &str,
                _sid: &str,
                _src: &BackendSpec,
                _dst: &BackendSpec,
                _auth_headers: &HeaderMap,
            ) -> Option<crate::types::PeerFetchResult> {
                self.fetch_calls.fetch_add(1, Ordering::SeqCst);
                let ok = self.fetch_ok.load(Ordering::SeqCst);
                Some(crate::types::PeerFetchResult {
                    ok,
                    transport: "rdma".to_string(),
                    stage: (!ok).then(|| "offer".to_string()),
                    outcome: if ok { "ok".to_string() } else { "cache_miss".to_string() },
                    message: String::new(),
                    bytes: if ok { 1024 } else { 0 },
                    offer_ms: Some(1.0),
                    transfer_ms: ok.then_some(2.0),
                    attach_ms: ok.then_some(0.5),
                    total_ms: 3.5,
                    terminal: !ok,
                    memory_refused: false,
                    duplicate: false,
                })
            }
        }

        let s1_hits = Arc::new(AtomicUsize::new(0));
        let s2_hits = Arc::new(AtomicUsize::new(0));
        let (s1_addr, s1_tx, s1_h) = spawn_counting_backend(Arc::clone(&s1_hits)).await;
        let (s2_addr, s2_tx, s2_h) = spawn_counting_backend(Arc::clone(&s2_hits)).await;

        let router = Router::builder(vec![
            make_spec("S1", s1_addr.port(), "studio1"),
            make_spec("S2", s2_addr.port(), "studio2"),
        ])
        .prober(StaticProber::new(&[("S1", true), ("S2", true)]))
        .build();
        let cluster = Arc::new(SpillTestCluster {
            fetch_ok: AtomicBool::new(false),
            s1_admits: AtomicBool::new(true),
            fetch_calls: AtomicUsize::new(0),
        });
        let mut state = ProxyState::new(Arc::clone(&router));
        state.cluster = Arc::clone(&cluster) as Arc<dyn ClusterApi>;
        let state = Arc::new(state);
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        let hdrs = [
            ("Content-Type", "application/json"),
            (SESSION_KEY_HEADER, "sess-spill-guard"),
        ];
        let seed_hdrs = [
            ("Content-Type", "application/json"),
            (SESSION_KEY_HEADER, "sess-spill-guard"),
            (PIN_GROUP_HEADER, "S1"),
        ];
        let chat = br#"{"model":"ds41","messages":[{"role":"user","content":"hello"}]}"#;

        // Seed sticky home on S1 via a real initial turn.
        let (st0, _, _) = http_send(addr, "POST", "/v1/chat/completions", &seed_hdrs, Some(chat))
            .await
            .unwrap();
        assert_eq!(st0, 200);
        assert_eq!(s1_hits.load(Ordering::SeqCst), 1);
        assert_eq!(s2_hits.load(Ordering::SeqCst), 0);

        assert!(router.acquire_inflight("S1"));
        let busy_s1 = router.wrap_acquired_inflight_with_phase("S1", false);

        // 1. Failed voluntary spill must abort and fall back to warm S1, never touching cold S2.
        let (st1, _, _) = http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
            .await
            .unwrap();
        assert_eq!(st1, 200);
        assert_eq!(cluster.fetch_calls.load(Ordering::SeqCst), 1);
        assert_eq!(s1_hits.load(Ordering::SeqCst), 2);
        assert_eq!(s2_hits.load(Ordering::SeqCst), 0);

        let (_, _, rec_raw) = http_send(addr, "GET", "/requests.json?limit=2", &[], None)
            .await
            .unwrap();
        let rec_json: Value = serde_json::from_slice(&rec_raw).unwrap();
        assert!(
            rec_json["recent"][0]["moved_from"].is_null(),
            "aborted spill served on warm home must not record moved_from"
        );

        // 2. Cooldown prevents repeated failed peer_fetch offers on subsequent turns while S1 is busy.
        let (st2, _, _) = http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
            .await
            .unwrap();
        assert_eq!(st2, 200);
        assert_eq!(cluster.fetch_calls.load(Ordering::SeqCst), 1);
        assert_eq!(s1_hits.load(Ordering::SeqCst), 3);
        assert_eq!(s2_hits.load(Ordering::SeqCst), 0);
        drop(busy_s1);

        // 2b. With S1 idle again, another turn proves sticky home stayed S1 (never overwritten to S2).
        let (st2b, _, _) = http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
            .await
            .unwrap();
        assert_eq!(st2b, 200);
        assert_eq!(s1_hits.load(Ordering::SeqCst), 4);
        assert_eq!(s2_hits.load(Ordering::SeqCst), 0);

        // 3. Compulsory reroute (S1 drained/non-admitting) MUST still proceed to S2 even when fetch fails.
        cluster.s1_admits.store(false, Ordering::SeqCst);
        let (st3, _, _) = http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
            .await
            .unwrap();
        assert_eq!(st3, 200);
        assert_eq!(s2_hits.load(Ordering::SeqCst), 1);

        // 4. Successful RDMA spill off busy S2 onto idle S1 commits new home S1.
        cluster.s1_admits.store(true, Ordering::SeqCst);
        cluster.fetch_ok.store(true, Ordering::SeqCst);
        assert!(router.acquire_inflight("S2"));
        let busy_s2 = router.wrap_acquired_inflight_with_phase("S2", false);
        let calls_before = cluster.fetch_calls.load(Ordering::SeqCst);
        let (st4, _, _) = http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
            .await
            .unwrap();
        assert_eq!(st4, 200);
        assert_eq!(cluster.fetch_calls.load(Ordering::SeqCst), calls_before + 1);
        assert_eq!(s1_hits.load(Ordering::SeqCst), 5);
        drop(busy_s2);

        // 4b. With S2 idle again, next turn stays on newly committed home S1.
        let (st4b, _, _) = http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
            .await
            .unwrap();
        assert_eq!(st4b, 200);
        assert_eq!(s1_hits.load(Ordering::SeqCst), 6);
        assert_eq!(s2_hits.load(Ordering::SeqCst), 1);

        let _ = (
            tx.send(true),
            s1_tx.send(true),
            s2_tx.send(true),
            handle.await,
            s1_h.await,
            s2_h.await,
        );
    }

    #[tokio::test]
    async fn concurrent_request_during_failing_spill_stays_on_warm_home_and_verdicts_behave() {
        use std::sync::atomic::AtomicUsize;
        use tokio::sync::Notify;

        async fn spawn_counting_backend(
            hits: Arc<AtomicUsize>,
        ) -> (std::net::SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, mut rx) = watch::channel(false);
            let h = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = rx.changed() => break,
                        res = listener.accept() => {
                            let Ok((mut sock, _)) = res else { break; };
                            let hits = Arc::clone(&hits);
                            tokio::spawn(async move {
                                let mut buf = vec![0u8; 4096];
                                let _ = sock.read(&mut buf).await;
                                hits.fetch_add(1, Ordering::SeqCst);
                                let payload = r#"{"id":"c","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":64,"completion_tokens":4,"prompt_tokens_details":{"cached_tokens":64}}}"#;
                                let resp = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                    payload.len(),
                                    payload
                                );
                                let _ = sock.write_all(resp.as_bytes()).await;
                            });
                        }
                    }
                }
            });
            (addr, tx, h)
        }

        struct GatedSpillCluster {
            gate: Arc<Notify>,
            entered: Arc<Notify>,
            block_first: AtomicBool,
            next_res: std::sync::Mutex<Option<crate::types::PeerFetchResult>>,
            fetch_calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl ClusterApi for GatedSpillCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
            async fn peer_fetch(
                &self,
                _key: &str,
                _sid: &str,
                _src: &BackendSpec,
                _dst: &BackendSpec,
                _auth_headers: &HeaderMap,
            ) -> Option<crate::types::PeerFetchResult> {
                self.fetch_calls.fetch_add(1, Ordering::SeqCst);
                if self.block_first.swap(false, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.gate.notified().await;
                }
                self.next_res.lock().unwrap().clone()
            }
        }

        let mk_res = |ok: bool, outcome: &str, memory_refused: bool, duplicate: bool| {
            crate::types::PeerFetchResult {
                ok,
                transport: "rdma".to_string(),
                stage: (!ok).then(|| "pull".to_string()),
                outcome: outcome.to_string(),
                message: String::new(),
                bytes: if ok { 1024 } else { 0 },
                offer_ms: Some(1.0),
                transfer_ms: ok.then_some(1.0),
                attach_ms: ok.then_some(0.5),
                total_ms: 2.5,
                terminal: !ok,
                memory_refused,
                duplicate,
            }
        };

        let s1_hits = Arc::new(AtomicUsize::new(0));
        let s2_hits = Arc::new(AtomicUsize::new(0));
        let (s1_addr, s1_tx, s1_h) = spawn_counting_backend(Arc::clone(&s1_hits)).await;
        let (s2_addr, s2_tx, s2_h) = spawn_counting_backend(Arc::clone(&s2_hits)).await;

        let router = Router::builder(vec![
            make_spec("S1", s1_addr.port(), "studio1"),
            make_spec("S2", s2_addr.port(), "studio2"),
        ])
        .prober(StaticProber::new(&[("S1", true), ("S2", true)]))
        .build();
        let gate = Arc::new(Notify::new());
        let entered = Arc::new(Notify::new());
        let cluster = Arc::new(GatedSpillCluster {
            gate: Arc::clone(&gate),
            entered: Arc::clone(&entered),
            block_first: AtomicBool::new(true),
            next_res: std::sync::Mutex::new(Some(mk_res(false, "import_no_room", true, true))),
            fetch_calls: AtomicUsize::new(0),
        });
        let mut state = ProxyState::new(Arc::clone(&router));
        state.cluster = Arc::clone(&cluster) as Arc<dyn ClusterApi>;
        let state = Arc::new(state);
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        let seed_hdrs = [
            ("Content-Type", "application/json"),
            (SESSION_KEY_HEADER, "sess-race"),
            (PIN_GROUP_HEADER, "S1"),
        ];
        let hdrs = [
            ("Content-Type", "application/json"),
            (SESSION_KEY_HEADER, "sess-race"),
        ];
        let chat = br#"{"model":"ds41","messages":[{"role":"user","content":"turn a"}]}"#;
        let (st0, _, _) = http_send(addr, "POST", "/v1/chat/completions", &seed_hdrs, Some(chat))
            .await
            .unwrap();
        assert_eq!(st0, 200);
        assert_eq!(s1_hits.load(Ordering::SeqCst), 1);

        assert!(router.acquire_inflight("S1"));
        let busy_s1 = router.wrap_acquired_inflight_with_phase("S1", false);

        // Request A enters async peer_fetch(S1 -> S2) which will return memory_refused+duplicate
        // (must NOT commit and must NOT cool down S1).
        let req_a = tokio::spawn(async move {
            let hdrs = [
                ("Content-Type", "application/json"),
                (SESSION_KEY_HEADER, "sess-race"),
            ];
            http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
                .await
                .unwrap()
        });
        entered.notified().await;

        // While A is blocked in peer_fetch, S2 holds A's inflight slot and sticky home MUST stay S1,
        // so concurrent Request B for the same key routes straight to warm S1 (0 hits on S2!).
        let (st_b, _, _) = http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
            .await
            .unwrap();
        assert_eq!(st_b, 200);
        assert_eq!(s1_hits.load(Ordering::SeqCst), 2, "concurrent B must stay on warm S1");
        assert_eq!(s2_hits.load(Ordering::SeqCst), 0, "concurrent B must never touch cold S2");

        gate.notify_one();
        let (st_a, _, _) = req_a.await.unwrap();
        assert_eq!(st_a, 200);
        assert_eq!(s1_hits.load(Ordering::SeqCst), 3, "aborted A must also fall back to warm S1");
        assert_eq!(s2_hits.load(Ordering::SeqCst), 0, "memory_refused+duplicate must abort spill");

        // Because import_no_room is a dst capacity refusal (not a source export error), S1 is NOT
        // cooled down; a subsequent duplicate=true && memory_refused=false fetch MUST commit to S2!
        *cluster.next_res.lock().unwrap() = Some(mk_res(false, "pull_409", false, true));
        let (st_c, _, _) = http_send(addr, "POST", "/v1/chat/completions", &hdrs, Some(chat))
            .await
            .unwrap();
        assert_eq!(st_c, 200);
        assert_eq!(
            s2_hits.load(Ordering::SeqCst),
            1,
            "non-source failure must not cool down spills, and duplicate without memory_refused must land on S2"
        );
        drop(busy_s1);

        let _ = (
            tx.send(true),
            s1_tx.send(true),
            s2_tx.send(true),
            handle.await,
            s1_h.await,
            s2_h.await,
        );
    }

    #[tokio::test]
    async fn low_priority_waits_for_queued_normal_then_takes_a_free_slot() {
        let router = Router::builder(vec![make_spec("A", 11311, "studio1")]).build();
        let state = ProxyState::new(router);
        let _active = state.priority_gate.enter_normal();
        let queued = state.priority_gate.queue_normal();
        let (_cancel_tx, mut cancel_rx) = watch::channel(false);
        let mut trail = Trail {
            t0: 0.0,
            held_ms: 0,
            moved_from: None,
            fetch: FetchNote::None,
        };
        let mut yielded_ms = 0;
        let low = yield_low_priority(&state, None, &mut cancel_rx, None, &mut trail, &mut yielded_ms, "gone");
        tokio::pin!(low);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut low).await.is_err(),
            "a queued normal request holds low-priority traffic despite free slots"
        );
        drop(queued);
        tokio::time::timeout(Duration::from_secs(2), low)
            .await
            .expect("free slots admit low-priority traffic while a normal request runs")
            .unwrap();
    }

    async fn yields_for(state: &ProxyState, during: Duration, release: impl FnOnce()) {
        let (_cancel_tx, mut cancel_rx) = watch::channel(false);
        let mut trail = Trail {
            t0: 0.0,
            held_ms: 0,
            moved_from: None,
            fetch: FetchNote::None,
        };
        let mut yielded_ms = 0;
        let low = yield_low_priority(state, None, &mut cancel_rx, None, &mut trail, &mut yielded_ms, "gone");
        tokio::pin!(low);
        assert!(tokio::time::timeout(during, &mut low).await.is_err(), "low priority must yield");
        release();
        tokio::time::timeout(Duration::from_secs(2), low)
            .await
            .expect("low priority must wake once released")
            .unwrap();
    }

    #[tokio::test]
    async fn parked_low_priority_wakes_when_long_prefill_starts_decoding() {
        let router = Router::builder(vec![make_spec("A", 11311, "studio1")]).build();
        let state = ProxyState::new(Arc::clone(&router));
        let _active = state.priority_gate.enter_normal();
        assert!(router.acquire_inflight("A"));
        let prefill = router.wrap_acquired_inflight_with_phase("A", true);
        yields_for(&state, Duration::from_millis(50), || prefill.phase_handle().mark_decoding()).await;
    }

    #[tokio::test]
    async fn sleeping_backend_is_not_low_priority_headroom() {
        let router = Router::builder(vec![
            make_spec("A", 11311, "studio1"),
            make_spec("B", 11312, "studio2"),
        ])
        .build();
        let cluster = Arc::new(FakeSleepCluster {
            sleeping: Mutex::new(vec!["B".into()]),
            wake_calls: Mutex::new(Vec::new()),
        });
        let state = ProxyState::new(Arc::clone(&router)).with_cluster(cluster);
        let normal = state.priority_gate.enter_normal();
        for _ in 0..4 {
            assert!(router.acquire_inflight("A"));
        }
        yields_for(&state, Duration::from_millis(50), || drop(normal)).await;
    }

    #[tokio::test]
    async fn low_priority_yields_while_a_normal_request_waits_for_admission() {
        struct HeldFirstAdmission {
            calls: AtomicUsize,
            release: Notify,
        }
        #[async_trait]
        impl ClusterApi for HeldFirstAdmission {
            async fn wait_admission_for(
                &self,
                _: Option<&str>,
                _: usize,
                _: usize,
                _: Option<&str>,
                _: Option<oneshot::Receiver<()>>,
                _: Duration,
            ) -> Result<u64, String> {
                if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    self.release.notified().await;
                }
                Ok(0)
            }
        }

        let backend = StubBackend::start("A", None).await;
        let cluster = Arc::new(HeldFirstAdmission {
            calls: AtomicUsize::new(0),
            release: Notify::new(),
        });
        let router = Router::builder(vec![make_spec("A", backend.addr.port(), "studio1")]).build();
        let state = Arc::new(
            ProxyState::new(router).with_cluster(Arc::clone(&cluster) as Arc<dyn ClusterApi>),
        );
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;
        let send = |priority: &'static str| {
            let body = json!({"model": "m", "messages": [{"role": "user", "content": priority}]})
                .to_string()
                .into_bytes();
            tokio::spawn(async move {
                http_send(addr, "POST", "/v1/chat/completions", &[("X-Priority", priority)], Some(&body))
                    .await
                    .unwrap()
            })
        };
        let reaches = |done: fn(&PriorityGate) -> bool| {
            let state = Arc::clone(&state);
            async move {
                tokio::time::timeout(Duration::from_secs(2), async {
                    while !done(&state.priority_gate) {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
            }
        };

        let normal = send("normal");
        reaches(|gate| gate.queued_normal() == 1).await.expect("normal queued in admission");
        let low = send("low");
        reaches(|gate| gate.low_waiters.load(Ordering::SeqCst) == 1)
            .await
            .expect("low must yield to the queued normal request despite free slots");

        cluster.release.notify_one();
        assert_eq!(normal.await.unwrap().0, 200);
        assert_eq!(low.await.unwrap().0, 200);
        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn low_priority_does_not_queue_when_other_serving_backend_is_idle() {
        let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port_a = listener_a.local_addr().unwrap().port();
        let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port_b = listener_b.local_addr().unwrap().port();

        let (entered_a_tx, mut entered_a_rx) = tokio::sync::mpsc::channel::<()>(2);
        let (release_a_tx, release_a_rx) = watch::channel(false);
        let b_hits = Arc::new(AtomicUsize::new(0));
        let b_hits_srv = Arc::clone(&b_hits);

        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener_a.accept().await {
                let entered = entered_a_tx.clone();
                let mut rel = release_a_rx.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let _ = entered.send(()).await;
                    let _ = rel.wait_for(|&v| v).await;
                    let body = r#"{"choices":[{"message":{"content":"a"}}]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener_b.accept().await {
                let hits = Arc::clone(&b_hits_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    hits.fetch_add(1, Ordering::SeqCst);
                    let body = r#"{"choices":[{"message":{"content":"b"}}]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let router = Router::builder(vec![
            make_spec("A", port_a, "studio1"),
            make_spec("B", port_b, "studio2"),
        ])
        .prober(StaticProber::new(&[("A", true), ("B", true)]))
        .build();
        let state = Arc::new(ProxyState::new(Arc::clone(&router)));
        let (addr, tx, handle) = spawn_test_server(Arc::clone(&state)).await;

        let norm_body = json!({"model": "m", "messages": [{"role": "user", "content": "interactive"}]})
            .to_string()
            .into_bytes();
        let low_body = json!({"model": "m", "messages": [{"role": "user", "content": "swarm"}]})
            .to_string()
            .into_bytes();

        let t_norm = tokio::spawn(async move {
            http_send(
                addr,
                "POST",
                "/v1/chat/completions",
                &[("X-DS41-Pin-Group", "A")],
                Some(&norm_body),
            )
            .await
            .unwrap()
        });
        entered_a_rx.recv().await.expect("normal entered backend A");

        // While normal is still held on A, a low-priority request must complete immediately on idle B
        // instead of waiting on the 30s PriorityGate timeout.
        let low_res = tokio::time::timeout(
            Duration::from_secs(2),
            http_send(
                addr,
                "POST",
                "/v1/chat/completions",
                &[("X-Priority", "low")],
                Some(&low_body),
            ),
        )
        .await
        .expect("low-priority request must not queue while backend B is idle")
        .unwrap();
        assert_eq!(low_res.0, 200);
        assert_eq!(b_hits.load(Ordering::SeqCst), 1);

        let _ = release_a_tx.send(true);
        assert_eq!(t_norm.await.unwrap().0, 200);
        let _ = tx.send(true);
        let _ = handle.await;
    }
}
