//! HTTP/1.1 proxy, route table, static dashboard serving, auth, and streaming relay.

pub mod relay;

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::router::{
    chat_cache_variant, fetch_metrics, is_memory_refusal, parse_request, rewrite_top_level_model,
    GenerationGuard, InflightGuard, Router, CONNECT_S, GENERATION_PATHS,
};
use crate::sidecar::{SidecarInflightGuard, SidecarPool};
use crate::stats::{HistoryQuery, StatsStore, StatsWindow};
use crate::types::{unix_now_s, BackendSpec, ClusterApi, DisplayApi, NoopCluster, SamplerApi};
use relay::{
    attach_request_meta, build_buffered_response, build_log_entry, connection_hop_headers,
    empty_body, extract_normalized_usage_counts, extract_request_meta, full_body, is_hop_header,
    peek_client_gone, read_buffered_400, start_streaming_relay_with_progress, Buffered400,
    ProxyBody, RelayProgress,
    RelayOutcome, RequestMeta, UsageTail, PIN_GROUP_HEADER, REQUEST_ID_HEADER, SESSION_KEY_HEADER,
};

pub const FEED_MAX: usize = 1000;
pub const FEED_DEFAULT_LIMIT: usize = 200;
pub const PROMPT_TAIL_CHARS_DEFAULT: usize = 500;
const MAX_CONTROL_JSON_BYTES: usize = 1048576;
const CONTROL_BODY_TIMEOUT: Duration = Duration::from_secs(15);
pub const MAX_REQUEST_BODY_BYTES: usize = 256 * 1024 * 1024;

const DASHBOARD_INDEX_HTML: &[u8] = include_bytes!("../../mlx_router/dashboard/index.html");
const DASHBOARD_APP_JS: &[u8] = include_bytes!("../../mlx_router/dashboard/app.js");
const DASHBOARD_RGL_CORE_JS: &[u8] = include_bytes!("../../mlx_router/dashboard/rgl-core.js");
const DASHBOARD_STYLE_CSS: &[u8] = include_bytes!("../../mlx_router/dashboard/style.css");

static REQ_ID_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_request_id() -> String {
    let seq = REQ_ID_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = (unix_now_s() * 1_000_000_000.0) as u64;
    let mut h = Sha256::new();
    h.update(nanos.to_le_bytes());
    h.update(seq.to_le_bytes());
    let digest = h.finalize();
    hex::encode(&digest[..8])
}

/// Feed, request log, and direct-row boundary wired by V2-U8 (with an in-memory default here).
#[async_trait]
pub trait FeedApi: Send + Sync {
    fn begin(&self, rid: &str, row: Value);
    fn update(&self, rid: &str, patch: Value);
    fn finish(&self, rid: &str, entry: Value);
    fn end(&self, rid: &str);
    fn write_log(&self, entry: &Value);
    fn request_log_stats(&self) -> Option<Value> {
        None
    }
    async fn requests_report(&self, limit: usize) -> Value;
    fn extract_prompt_tail(&self, req: Option<&Value>, limit: usize) -> Option<String>;
}

/// Standalone in-memory `FeedApi` implementation used when V2-U3 is not wired yet.
pub struct InMemoryFeed {
    max_size: usize,
    inner: Mutex<InMemoryFeedInner>,
}

struct InMemoryFeedInner {
    inflight: BTreeMap<String, Value>,
    recent: VecDeque<Value>,
}

impl InMemoryFeed {
    pub fn new(max_size: usize) -> Self {
        Self {
            max_size,
            inner: Mutex::new(InMemoryFeedInner {
                inflight: BTreeMap::new(),
                recent: VecDeque::with_capacity(max_size.min(1024)),
            }),
        }
    }
}

impl Default for InMemoryFeed {
    fn default() -> Self {
        Self::new(FEED_MAX)
    }
}

#[async_trait]
impl FeedApi for InMemoryFeed {
    fn begin(&self, rid: &str, row: Value) {
        let mut inner = self.inner.lock().expect("in-memory feed poisoned");
        inner.inflight.insert(rid.to_string(), row);
    }

    fn update(&self, rid: &str, patch: Value) {
        let mut inner = self.inner.lock().expect("in-memory feed poisoned");
        if let (Some(Value::Object(row)), Value::Object(p)) = (inner.inflight.get_mut(rid), patch) {
            for (k, v) in p {
                row.insert(k, v);
            }
        }
    }

    fn finish(&self, rid: &str, entry: Value) {
        let mut inner = self.inner.lock().expect("in-memory feed poisoned");
        inner.inflight.remove(rid);
        if self.max_size > 0 {
            if inner.recent.len() >= self.max_size {
                inner.recent.pop_front();
            }
            inner.recent.push_back(entry);
        }
    }

    fn end(&self, rid: &str) {
        let mut inner = self.inner.lock().expect("in-memory feed poisoned");
        inner.inflight.remove(rid);
    }

    fn write_log(&self, _entry: &Value) {}

    async fn requests_report(&self, limit: usize) -> Value {
        let now = unix_now_s();
        let (live, recent) = {
            let inner = self.inner.lock().expect("in-memory feed poisoned");
            let mut live: Vec<Value> = inner
                .inflight
                .values()
                .map(|row| {
                    let mut cloned = row.clone();
                    if let Some(obj) = cloned.as_object_mut() {
                        let ts_start = obj.get("ts_start").and_then(|v| v.as_f64()).unwrap_or(now);
                        let age = ((now - ts_start) * 10.0).round() / 10.0;
                        obj.insert("age_s".into(), Value::from(age));
                    }
                    cloned
                })
                .collect();
            live.sort_by(|a, b| {
                let ta = a.get("ts_start").and_then(|v| v.as_f64()).unwrap_or(0.0);
                let tb = b.get("ts_start").and_then(|v| v.as_f64()).unwrap_or(0.0);
                ta.total_cmp(&tb)
            });
            let recent: Vec<Value> = inner.recent.iter().rev().take(limit).cloned().collect();
            (live, recent)
        };
        serde_json::json!({
            "now": (now * 1000.0).round() / 1000.0,
            "inflight": live,
            "recent": recent,
            "seeded": 0,
            "direct": {},
        })
    }

    fn extract_prompt_tail(&self, req: Option<&Value>, limit: usize) -> Option<String> {
        let obj = req?.as_object()?;
        if limit == 0 {
            return None;
        }
        let raw = obj
            .get("messages")
            .and_then(|m| m.as_array())
            .and_then(|arr| arr.last())
            .and_then(|m| m.get("content"))
            .and_then(|c| c.as_str())
            .or_else(|| obj.get("prompt").and_then(|p| p.as_str()))?;
        let chars: Vec<char> = raw.chars().collect();
        let start = chars.len().saturating_sub(limit);
        let tail: String = chars[start..].iter().collect();
        if tail.is_empty() {
            None
        } else {
            Some(tail)
        }
    }
}

/// Shared state held by the Hyper HTTP/1.1 proxy server.
pub struct ProxyState {
    pub router: Arc<Router>,
    pub sampler: Option<Arc<dyn SamplerApi>>,
    pub display: Option<Arc<dyn DisplayApi>>,
    pub cluster: Arc<dyn ClusterApi>,
    pub feed: Arc<dyn FeedApi>,
    pub stats_store: Option<Arc<StatsStore>>,
    pub sidecar: Option<Arc<SidecarPool>>,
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
            feed: Arc::new(InMemoryFeed::default()),
            stats_store: None,
            sidecar: None,
            read_timeout: Duration::from_secs(3600),
            prompt_tail_chars: PROMPT_TAIL_CHARS_DEFAULT,
        }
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

// --- Auth, URL Path Classification & Helpers ---

pub fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

pub fn check_api_key(offered: Option<&str>, expected: Option<&str>) -> bool {
    let (Some(a), Some(b)) = (offered, expected) else {
        return false;
    };
    if a.is_empty() || b.is_empty() {
        return false;
    }
    a.as_bytes().ct_eq(b.as_bytes()).into()
}

pub fn feed_allowed(client_ip: IpAddr, headers: &HeaderMap, api_key: Option<&str>) -> bool {
    if is_loopback_ip(client_ip) {
        return true;
    }
    let Some(expected) = api_key else {
        return false;
    };
    let bearer = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| {
            if s.len() >= 7 && s[..7].eq_ignore_ascii_case("bearer ") {
                Some(s[7..].trim())
            } else {
                None
            }
        });
    let x_api_key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim);
    check_api_key(bearer, Some(expected)) || check_api_key(x_api_key, Some(expected))
}

pub fn metrics_for_caller(data: &[u8], allowed: bool) -> Vec<u8> {
    if allowed {
        return data.to_vec();
    }
    let Ok(mut val) = serde_json::from_slice::<Value>(data) else {
        return data.to_vec();
    };
    let Some(obj) = val.as_object_mut() else {
        return data.to_vec();
    };
    if obj.remove("recent_requests").is_none() {
        return data.to_vec();
    }
    serde_json::to_vec(obj).unwrap_or_else(|_| data.to_vec())
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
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
    if parts.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", parts.join("/"))
    }
}

fn extract_raw_path(raw_uri: &str) -> &str {
    let trimmed = if raw_uri.len() >= 7 && raw_uri[..7].eq_ignore_ascii_case("http://") {
        raw_uri[7..]
            .find('/')
            .map(|i| &raw_uri[7 + i..])
            .unwrap_or("/")
    } else if raw_uri.len() >= 8 && raw_uri[..8].eq_ignore_ascii_case("https://") {
        raw_uri[8..]
            .find('/')
            .map(|i| &raw_uri[8 + i..])
            .unwrap_or("/")
    } else {
        raw_uri
    };
    let no_frag = trimmed.split('#').next().unwrap_or(trimmed);
    no_frag.split('?').next().unwrap_or(no_frag)
}

pub fn is_under(raw_uri: &str, root: &str) -> bool {
    let target = extract_raw_path(raw_uri);
    let decoded = percent_decode(target).to_ascii_lowercase();
    let collapsed = format!("/{}", decoded.trim_start_matches('/'));
    let norm = posix_normpath(&collapsed);
    let root_slash = format!("{root}/");
    collapsed == root || collapsed.starts_with(&root_slash) || norm == root || norm.starts_with(&root_slash)
}

pub fn is_cache_path(raw_uri: &str) -> bool {
    is_under(raw_uri, "/v1/cache")
}

pub fn is_internal_path(raw_uri: &str) -> bool {
    is_under(raw_uri, "/v1/internal")
}

pub fn is_display_path(raw_uri: &str) -> bool {
    is_under(raw_uri, "/display") || is_under(raw_uri, "/layout") || is_under(raw_uri, "/ingest")
}

pub fn is_browser_asset(path: &str) -> bool {
    matches!(path, "/favicon" | "/robots.txt" | "/dashboard/favicon.ico")
        || path.starts_with("/favicon.")
        || path.starts_with("/apple-touch-icon")
        || path.starts_with("/.well-known/")
}

fn parse_query_params(raw_uri: &str) -> Vec<(String, String)> {
    let Some((_, q)) = raw_uri.split_once('?') else {
        return Vec::new();
    };
    let q = q.split('#').next().unwrap_or(q);
    q.split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((k, v)) => (
                percent_decode(&k.replace('+', " ")),
                percent_decode(&v.replace('+', " ")),
            ),
            None => (percent_decode(&pair.replace('+', " ")), String::new()),
        })
        .collect()
}

fn query_param<'a>(params: &'a [(String, String)], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
        .filter(|v| !v.is_empty())
}

fn json_reply(status: StatusCode, body: &[u8]) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .header(http::header::CONTENT_LENGTH, body.len().to_string())
        .body(full_body(Bytes::copy_from_slice(body)))
        .expect("valid json reply")
}

fn json_reply_close(status: StatusCode, body: &[u8]) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .header(http::header::CONTENT_LENGTH, body.len().to_string())
        .header(http::header::CONNECTION, "close")
        .body(full_body(Bytes::copy_from_slice(body)))
        .expect("valid json close reply")
}

fn json_value_reply(status: StatusCode, val: &Value) -> Response<ProxyBody> {
    let bytes = serde_json::to_vec(val).unwrap_or_else(|_| b"{}".to_vec());
    json_reply(status, &bytes)
}

fn bytes_reply(status: StatusCode, body: &'static [u8], ctype: &'static str) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, ctype)
        .header(http::header::CONTENT_LENGTH, body.len().to_string())
        .body(full_body(Bytes::from_static(body)))
        .expect("valid static reply")
}

fn vec_reply(status: StatusCode, body: Vec<u8>, ctype: &str) -> Response<ProxyBody> {
    let ct_hv = HeaderValue::from_str(ctype)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, ct_hv)
        .header(http::header::CONTENT_LENGTH, body.len().to_string())
        .body(full_body(Bytes::from(body)))
        .expect("valid vec reply")
}

fn not_found_reply() -> Response<ProxyBody> {
    json_reply(StatusCode::NOT_FOUND, br#"{"error":"not found"}"#)
}

fn method_not_allowed_reply(allowed: &[&str]) -> Response<ProxyBody> {
    const BODY: &[u8] = br#"{"error":"method not allowed"}"#;
    Response::builder()
        .status(StatusCode::METHOD_NOT_ALLOWED)
        .header(http::header::CONTENT_TYPE, "application/json")
        .header(http::header::ALLOW, allowed.join(", "))
        .header(http::header::CONTENT_LENGTH, BODY.len().to_string())
        .body(full_body(Bytes::from_static(BODY)))
        .expect("valid 405 reply")
}

fn route_allowed_methods(path: &str) -> Option<&'static [&'static str]> {
    match path {
        "/" | "/health" | "/router.json" | "/stats.json" | "/stats/history.json"
        | "/requests.json" | "/backends.json" | "/metrics.json" | "/dashboard"
        | "/display/state.json" | "/display/frame.png" | "/display/frame.rgb" => Some(&["GET"]),
        "/display/select" | "/display/mirror" | "/layout" | "/ingest" | "/cluster/mode" => {
            Some(&["POST"])
        }
        _ if path.starts_with("/dashboard/") => Some(&["GET"]),
        _ => None,
    }
}

fn serve_dashboard(path: &str) -> Response<ProxyBody> {
    if path == "/dashboard" || path == "/dashboard/" {
        return bytes_reply(StatusCode::OK, DASHBOARD_INDEX_HTML, "text/html; charset=utf-8");
    }
    let Some(raw_rel) = path.strip_prefix("/dashboard/") else {
        return not_found_reply();
    };
    if raw_rel.contains('\\') || raw_rel.contains('\0') {
        return not_found_reply();
    }
    let rel = percent_decode(raw_rel);
    if rel.contains('\\') || rel.contains('\0') || rel.starts_with('/') {
        return not_found_reply();
    }
    if rel
        .split('/')
        .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return not_found_reply();
    }
    match rel.as_str() {
        "index.html" => bytes_reply(StatusCode::OK, DASHBOARD_INDEX_HTML, "text/html; charset=utf-8"),
        "app.js" => bytes_reply(
            StatusCode::OK,
            DASHBOARD_APP_JS,
            "application/javascript; charset=utf-8",
        ),
        "rgl-core.js" => bytes_reply(
            StatusCode::OK,
            DASHBOARD_RGL_CORE_JS,
            "application/javascript; charset=utf-8",
        ),
        "style.css" => bytes_reply(StatusCode::OK, DASHBOARD_STYLE_CSS, "text/css; charset=utf-8"),
        "favicon.ico" => Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(empty_body())
            .expect("valid 204"),
        _ => not_found_reply(),
    }
}

async fn read_json_control_body(
    req: Request<Incoming>,
) -> Result<Map<String, Value>, Box<Response<ProxyBody>>> {
    if req.headers().contains_key(http::header::TRANSFER_ENCODING) {
        return Err(Box::new(json_reply_close(
            StatusCode::BAD_REQUEST,
            br#"{"error":"chunked body not supported"}"#,
        )));
    }
    let cl = req
        .headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<usize>().ok());
    let Some(cl) = cl else {
        return Err(Box::new(json_reply(
            StatusCode::BAD_REQUEST,
            br#"{"error":"invalid content length"}"#,
        )));
    };
    if cl == 0 || cl > MAX_CONTROL_JSON_BYTES {
        if cl > MAX_CONTROL_JSON_BYTES {
            return Err(Box::new(json_reply_close(
                StatusCode::BAD_REQUEST,
                br#"{"error":"invalid content length"}"#,
            )));
        }
        return Err(Box::new(json_reply(
            StatusCode::BAD_REQUEST,
            br#"{"error":"invalid content length"}"#,
        )));
    }
    let collected = match tokio::time::timeout(
        CONTROL_BODY_TIMEOUT,
        Limited::new(req.into_body(), MAX_CONTROL_JSON_BYTES).collect(),
    )
    .await
    {
        Ok(Ok(c)) => c,
        Ok(Err(_)) => {
            return Err(Box::new(json_reply_close(
                StatusCode::BAD_REQUEST,
                br#"{"error":"invalid json"}"#,
            )));
        }
        Err(_) => {
            return Err(Box::new(json_reply_close(
                StatusCode::REQUEST_TIMEOUT,
                br#"{"error":"request body timeout"}"#,
            )));
        }
    };
    let bytes = collected.to_bytes();
    let Ok(val) = serde_json::from_slice::<Value>(&bytes) else {
        return Err(Box::new(json_reply(
            StatusCode::BAD_REQUEST,
            br#"{"error":"invalid json"}"#,
        )));
    };
    match val {
        Value::Object(map) => Ok(map),
        _ => Err(Box::new(json_reply(
            StatusCode::BAD_REQUEST,
            br#"{"error":"expected json object"}"#,
        ))),
    }
}

fn ingest_key_ok(headers: &HeaderMap, display: &dyn DisplayApi) -> bool {
    let offered = headers.get("x-api-key").and_then(|v| v.to_str().ok());
    let expected = display.ingest_key();
    check_api_key(offered, expected.as_deref())
}

async fn handle_display_route(
    req: Request<Incoming>,
    path: &str,
    params: &[(String, String)],
    client_ip: IpAddr,
    state: &ProxyState,
) -> Response<ProxyBody> {
    let Some(display) = state.display.as_ref() else {
        return not_found_reply();
    };
    let method = req.method().clone();
    let is_feed_caller = feed_allowed(client_ip, req.headers(), state.router.api_key());

    if method == Method::GET {
        match path {
            "/display/state.json" => {
                let st = display.state(is_feed_caller);
                return json_value_reply(StatusCode::OK, &st);
            }
            "/display/frame.png" => {
                let layout = query_param(params, "layout");
                return match display.frame_png(layout) {
                    Ok(bytes) => vec_reply(StatusCode::OK, bytes, "image/png"),
                    Err(err) => json_value_reply(
                        StatusCode::BAD_REQUEST,
                        &serde_json::json!({"error": err}),
                    ),
                };
            }
            "/display/frame.rgb" => {
                let layout = query_param(params, "layout");
                return match display.frame_rgb(layout) {
                    Ok(bytes) => vec_reply(StatusCode::OK, bytes, "application/octet-stream"),
                    Err(err) => json_value_reply(
                        StatusCode::BAD_REQUEST,
                        &serde_json::json!({"error": err}),
                    ),
                };
            }
            _ => {
                if let Some(allowed) = route_allowed_methods(path) {
                    return method_not_allowed_reply(allowed);
                }
                return not_found_reply();
            }
        }
    }

    if method == Method::POST {
        match path {
            "/display/select" | "/layout" => {
                let authorized = if path == "/display/select" {
                    is_feed_caller || ingest_key_ok(req.headers(), display.as_ref())
                } else {
                    ingest_key_ok(req.headers(), display.as_ref())
                };
                if !authorized {
                    return json_reply(StatusCode::UNAUTHORIZED, br#"{"error":"unauthorized"}"#);
                }
                let payload = match read_json_control_body(req).await {
                    Ok(p) => p,
                    Err(resp) => return *resp,
                };
                let Some(layout) = payload.get("layout").and_then(|v| v.as_str()) else {
                    return json_reply(
                        StatusCode::BAD_REQUEST,
                        br#"{"error":"expected string layout"}"#,
                    );
                };
                return match display.select(layout) {
                    Ok(res) => json_value_reply(StatusCode::OK, &res),
                    Err(err) => json_value_reply(
                        StatusCode::BAD_REQUEST,
                        &serde_json::json!({"error": err}),
                    ),
                };
            }
            "/display/mirror" => {
                if !is_feed_caller {
                    return json_reply(StatusCode::UNAUTHORIZED, br#"{"error":"unauthorized"}"#);
                }
                let payload = match read_json_control_body(req).await {
                    Ok(p) => p,
                    Err(resp) => return *resp,
                };
                let Some(enabled) = payload.get("enabled").and_then(|v| v.as_bool()) else {
                    return json_reply(
                        StatusCode::BAD_REQUEST,
                        br#"{"error":"expected boolean enabled"}"#,
                    );
                };
                return json_value_reply(StatusCode::OK, &display.set_mirror(enabled));
            }
            "/ingest" => {
                if !ingest_key_ok(req.headers(), display.as_ref()) {
                    return json_reply(StatusCode::UNAUTHORIZED, br#"{"error":"unauthorized"}"#);
                }
                let payload = match read_json_control_body(req).await {
                    Ok(p) => p,
                    Err(resp) => return *resp,
                };
                return match display.ingest(&Value::Object(payload)) {
                    Ok(()) => json_reply(StatusCode::OK, br#"{"ok":true}"#),
                    Err(err) => json_value_reply(
                        StatusCode::BAD_REQUEST,
                        &serde_json::json!({"error": err}),
                    ),
                };
            }
            _ => {
                if let Some(allowed) = route_allowed_methods(path) {
                    return method_not_allowed_reply(allowed);
                }
                return not_found_reply();
            }
        }
    }

    if let Some(allowed) = route_allowed_methods(path) {
        method_not_allowed_reply(allowed)
    } else {
        not_found_reply()
    }
}

async fn handle_node_metrics(
    node: &str,
    allowed: bool,
    state: &ProxyState,
) -> Response<ProxyBody> {
    if let Some((code, data, ctype)) = state.cluster.node_metrics_override(node).await {
        let filtered = if code == 200 {
            metrics_for_caller(&data, allowed)
        } else {
            data
        };
        return vec_reply(
            StatusCode::from_u16(code).unwrap_or(StatusCode::OK),
            filtered,
            &ctype,
        );
    }

    let Some(backend) = state.router.backend_by_box(node) else {
        return json_value_reply(
            StatusCode::NOT_FOUND,
            &serde_json::json!({"error": "unknown node", "node": node}),
        );
    };
    let (status, data, ctype) =
        fetch_metrics(&backend, state.router.api_key(), Duration::from_secs(2)).await;
    if status == 502 {
        return json_value_reply(
            StatusCode::SERVICE_UNAVAILABLE,
            &serde_json::json!({"error": "down", "node": node}),
        );
    }
    let filtered = metrics_for_caller(&data, allowed);
    vec_reply(
        StatusCode::from_u16(status).unwrap_or(StatusCode::OK),
        filtered,
        &ctype,
    )
}

fn build_fetch_auth_headers(
    req_headers: &HeaderMap,
    rid: &str,
    client_ip: IpAddr,
    router_api_key: Option<&str>,
) -> HeaderMap {
    let mut out = HeaderMap::new();
    let mut has_auth = false;
    if let Some(auth) = req_headers.get(http::header::AUTHORIZATION) {
        out.insert(http::header::AUTHORIZATION, auth.clone());
        has_auth = true;
    }
    if let Some(xk) = req_headers.get("x-api-key") {
        if let Ok(name) = HeaderName::from_bytes(b"x-api-key") {
            out.insert(name, xk.clone());
            has_auth = true;
        }
    }
    if !has_auth && is_loopback_ip(client_ip) {
        if let Some(key) = router_api_key.map(str::trim).filter(|s| !s.is_empty()) {
            if let Ok(hv) = HeaderValue::from_str(&format!("Bearer {key}")) {
                out.insert(http::header::AUTHORIZATION, hv);
            }
        }
    }
    if let Ok(hv) = HeaderValue::from_str(rid) {
        out.insert(HeaderName::from_static("x-ds41-request-id"), hv);
    }
    out
}

fn is_live_model_alias(model: &str) -> bool {
    model.trim().eq_ignore_ascii_case("live")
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

fn sha256_prefix16(key: &str) -> String {
    let mut h = Sha256::new();
    h.update(key.as_bytes());
    hex::encode(&h.finalize()[..8])
}

struct ClientGoneMonitor {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for ClientGoneMonitor {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn spawn_client_gone_monitor(
    stream: Option<&Arc<TcpStream>>,
) -> (
    Option<tokio::sync::oneshot::Receiver<()>>,
    Option<ClientGoneMonitor>,
) {
    let Some(s) = stream else {
        return (None, None);
    };
    if peek_client_gone(s) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let _ = tx.send(());
        return (Some(rx), None);
    }
    let s = Arc::clone(s);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut tx = Some(tx);
        loop {
            tokio::time::sleep(Duration::from_millis(25)).await;
            if peek_client_gone(&s) {
                if let Some(sender) = tx.take() {
                    let _ = sender.send(());
                }
                break;
            }
            if tx.as_ref().is_some_and(|t| t.is_closed()) {
                break;
            }
        }
    });
    (Some(rx), Some(ClientGoneMonitor { task }))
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

/// Core HTTP request handler invoked by `serve_listener`.
/// Returning `Err(...)` aborts the TCP connection before headers commit (used for truncated buffered 400).
pub async fn handle_request(
    req: Request<Incoming>,
    client_ip: IpAddr,
    state: Arc<ProxyState>,
) -> std::io::Result<Response<ProxyBody>> {
    handle_request_with_stream(req, client_ip, state, None).await
}

fn verify_control_post_origin(headers: &HeaderMap) -> Result<(), (StatusCode, &'static [u8])> {
    let media_type = headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.split(';').next().unwrap_or("").trim().to_ascii_lowercase());
    if media_type.as_deref() != Some("application/json") {
        return Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            br#"{"error":"expected application/json content-type"}"#,
        ));
    }
    if let Some(raw_sfs) = headers.get("sec-fetch-site") {
        let Ok(sfs) = raw_sfs.to_str() else {
            return Err((
                StatusCode::FORBIDDEN,
                br#"{"error":"cross-origin request blocked"}"#,
            ));
        };
        let s = sfs.trim().to_ascii_lowercase();
        if s != "same-origin" && s != "none" {
            return Err((
                StatusCode::FORBIDDEN,
                br#"{"error":"cross-origin request blocked"}"#,
            ));
        }
    }
    if let Some(raw_origin) = headers.get(http::header::ORIGIN) {
        let Ok(origin) = raw_origin.to_str() else {
            return Err((
                StatusCode::FORBIDDEN,
                br#"{"error":"cross-origin request blocked"}"#,
            ));
        };
        let origin_auth = origin
            .trim()
            .strip_prefix("http://")
            .or_else(|| origin.trim().strip_prefix("https://"))
            .map(|rest| rest.trim_end_matches('/'));
        let host = headers
            .get(http::header::HOST)
            .and_then(|v| v.to_str().ok())
            .map(str::trim);
        match (origin_auth, host) {
            (Some(oa), Some(h)) if !h.is_empty() && oa.eq_ignore_ascii_case(h) => {}
            _ => {
                return Err((
                    StatusCode::FORBIDDEN,
                    br#"{"error":"cross-origin request blocked"}"#,
                ));
            }
        }
    }
    Ok(())
}

fn finalize_request_record(
    feed: &dyn FeedApi,
    stats_store: Option<&StatsStore>,
    rid: &str,
    mut entry: Value,
    meta: &RequestMeta,
    usage: Option<&Value>,
    is_post: bool,
) {
    let ts_end = entry
        .get("ts_end")
        .and_then(Value::as_f64)
        .unwrap_or_else(unix_now_s);
    let active_wh = stats_store.and_then(|st| st.finish_request_energy(rid, ts_end));
    attach_request_meta(&mut entry, meta, active_wh);
    let path_str = entry
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let norm_counts = if usage.is_some() {
        Some(extract_normalized_usage_counts(&path_str, usage))
    } else {
        None
    };
    if let (Some((norm_pt, _, _)), Some(obj)) = (norm_counts, entry.as_object_mut()) {
        if let Some(npt) = norm_pt {
            if path_str == "/v1/messages"
                || obj.get("prompt_tokens").and_then(Value::as_u64) != Some(npt)
            {
                obj.insert("stats_prompt_tokens".into(), Value::from(npt));
            }
        }
        if let Some(cc) = usage
            .and_then(Value::as_object)
            .and_then(|u| u.get("cache_creation_input_tokens"))
            .and_then(Value::as_u64)
        {
            obj.insert("cache_creation_tokens".into(), Value::from(cc));
        }
    }
    feed.finish(rid, entry.clone());
    if is_post {
        feed.write_log(&entry);
        if let Some(st) = stats_store {
            if let Some(mut row) = crate::stats::row_from_log_entry(&entry, active_wh) {
                if let Some((norm_pt, norm_ct, norm_ctok)) = norm_counts {
                    row.prompt_tokens = norm_pt;
                    row.cached_tokens = norm_ct;
                    row.completion_tokens = norm_ctok;
                }
                st.record_request(row);
            }
        }
    }
}

async fn handle_request_with_stream(
    req: Request<Incoming>,
    client_ip: IpAddr,
    state: Arc<ProxyState>,
    peek_stream: Option<Arc<TcpStream>>,
) -> std::io::Result<Response<ProxyBody>> {
    let raw_uri = req.uri().to_string();
    let method = req.method().clone();
    if method == Method::CONNECT {
        return Ok(method_not_allowed_reply(&["GET", "POST", "HEAD"]));
    }
    let path = extract_raw_path(&raw_uri).to_string();
    let params = parse_query_params(&raw_uri);

    // Block /v1/cache* and /v1/internal* unconditionally.
    if is_cache_path(&raw_uri) || is_internal_path(&raw_uri) {
        return Ok(not_found_reply());
    }

    // Router does not expose Prometheus /metrics (only /metrics.json?node=<name>);
    // return 404 directly so local scrapers (e.g. mlxtop) do not pollute Live & Recent Requests
    // or router error counters.
    if is_under(&raw_uri, "/metrics") {
        return Ok(not_found_reply());
    }

    // Display routes (/display/*, /layout, /ingest).
    if is_display_path(&raw_uri) {
        return Ok(handle_display_route(req, &path, &params, client_ip, &state).await);
    }

    // Known local GET routes.
    if method == Method::GET {
        match path.as_str() {
            "/" => {
                return Ok(Response::builder()
                    .status(StatusCode::FOUND)
                    .header(http::header::LOCATION, "/dashboard")
                    .header(http::header::CONTENT_LENGTH, "0")
                    .body(empty_body())
                    .expect("valid 302"));
            }
            "/health" => {
                if state.router.any_healthy().await {
                    return Ok(json_reply(StatusCode::OK, br#"{"status":"ok"}"#));
                }
                return Ok(json_reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    br#"{"status":"no backend"}"#,
                ));
            }
            "/router.json" => {
                state.cluster.scan_drains();
                let mut report = state.router.report(state.cluster.as_ref());
                if let Some(ref sc) = state.sidecar {
                    if let Some(obj) = report.as_object_mut() {
                        obj.insert("sidecar".into(), sc.report());
                    }
                }
                return Ok(json_value_reply(StatusCode::OK, &report));
            }
            "/stats.json" => {
                let stats = state.router.stats(state.cluster.as_ref()).await;
                return Ok(json_value_reply(StatusCode::OK, &stats));
            }
            "/stats/history.json" => {
                if !feed_allowed(client_ip, req.headers(), state.router.api_key()) {
                    return Ok(json_reply(
                        StatusCode::UNAUTHORIZED,
                        br#"{"error":"/stats/history.json needs the router API key (Authorization: Bearer or x-api-key)"}"#,
                    ));
                }
                let Some(store) = state.stats_store.as_ref() else {
                    return Ok(json_reply(
                        StatusCode::SERVICE_UNAVAILABLE,
                        br#"{"error":"stats store disabled"}"#,
                    ));
                };
                let window_raw = query_param(&params, "window").unwrap_or("7d");
                let Some(window) = StatsWindow::parse(window_raw) else {
                    return Ok(json_reply(
                        StatusCode::BAD_REQUEST,
                        br#"{"error":"invalid window; expected one of 5m, 15m, 1h, 8h, 1d, 7d, 30d, 90d, 365d, lifetime"}"#,
                    ));
                };
                let opt_param = |k: &str| {
                    query_param(&params, k)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                };
                let flag_param = |k: &str| {
                    query_param(&params, k)
                        .map(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
                        .unwrap_or(false)
                };
                let query = HistoryQuery {
                    window,
                    model: opt_param("model"),
                    model_missing: flag_param("model_missing"),
                    swarm: opt_param("swarm"),
                    member: opt_param("member"),
                    member_missing: flag_param("member_missing"),
                    session: opt_param("session"),
                    now: unix_now_s(),
                };
                return Ok(match store.query_history(query).await {
                    Ok(report) => json_value_reply(StatusCode::OK, &report),
                    Err(err) => json_value_reply(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &serde_json::json!({"error": err}),
                    ),
                });
            }
            "/requests.json" => {
                if !feed_allowed(client_ip, req.headers(), state.router.api_key()) {
                    return Ok(json_reply(
                        StatusCode::UNAUTHORIZED,
                        br#"{"error":"/requests.json needs the router API key (Authorization: Bearer or x-api-key)"}"#,
                    ));
                }
                let limit = query_param(&params, "limit")
                    .and_then(|s| s.parse::<isize>().ok())
                    .map(|v| v.clamp(0, FEED_MAX as isize) as usize)
                    .unwrap_or(FEED_DEFAULT_LIMIT);
                let report = state.feed.requests_report(limit).await;
                return Ok(json_value_reply(StatusCode::OK, &report));
            }
            "/backends.json" => {
                let Some(sampler) = state.sampler.as_ref() else {
                    return Ok(json_reply(
                        StatusCode::SERVICE_UNAVAILABLE,
                        br#"{"error":"sampler unavailable"}"#,
                    ));
                };
                return Ok(json_value_reply(StatusCode::OK, &sampler.snapshot()));
            }
            "/dashboard" => return Ok(serve_dashboard("/dashboard")),
            _ if path.starts_with("/dashboard/") => return Ok(serve_dashboard(&path)),
            _ if is_browser_asset(&path) => {
                return Ok(Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .body(empty_body())
                    .expect("valid 204"));
            }
            "/metrics.json" => {
                if let Some(node) = query_param(&params, "node") {
                    let allowed = feed_allowed(client_ip, req.headers(), state.router.api_key());
                    return Ok(handle_node_metrics(node, allowed, &state).await);
                }
            }
            _ => {}
        }
    }

    if method == Method::POST && path == "/cluster/mode" {
        if !feed_allowed(client_ip, req.headers(), state.router.api_key()) {
            return Ok(json_reply(
                StatusCode::UNAUTHORIZED,
                br#"{"error":"unauthorized"}"#,
            ));
        }
        if let Err((status, body)) = verify_control_post_origin(req.headers()) {
            return Ok(json_reply(status, body));
        }
        let payload = match read_json_control_body(req).await {
            Ok(p) => p,
            Err(resp) => return Ok(*resp),
        };
        let Some(mode) = payload.get("mode").and_then(|v| v.as_str()) else {
            return Ok(json_reply(
                StatusCode::BAD_REQUEST,
                br#"{"error":"expected string mode"}"#,
            ));
        };
        return Ok(match state.cluster.set_cluster_mode(mode) {
            Ok(res) => json_value_reply(StatusCode::OK, &res),
            Err((code, err)) => json_value_reply(
                StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST),
                &serde_json::json!({"error": err}),
            ),
        });
    }

    if let Some(allowed) = route_allowed_methods(&path) {
        if !allowed.iter().any(|&m| m == method.as_str()) {
            return Ok(method_not_allowed_reply(allowed));
        }
    }

    // Capture request entry timestamps before reading the body so total_ms includes upload time.
    let ts_start = unix_now_s();
    let t_req_start = state.router.now();

    // Read request body (rejecting chunked POST/PUT/PATCH and enforcing size + read timeout bounds).
    let (parts, incoming_body) = req.into_parts();
    if matches!(method, Method::POST | Method::PUT | Method::PATCH)
        && parts.headers.contains_key(http::header::TRANSFER_ENCODING)
    {
        return Ok(json_reply_close(
            StatusCode::BAD_REQUEST,
            br#"{"error":"chunked request body not supported"}"#,
        ));
    }

    if let Some(cl_hdr) = parts.headers.get(http::header::CONTENT_LENGTH) {
        let Some(cl) = cl_hdr
            .to_str()
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
        else {
            return Ok(json_reply_close(
                StatusCode::BAD_REQUEST,
                br#"{"error":"invalid content length"}"#,
            ));
        };
        if cl > MAX_REQUEST_BODY_BYTES {
            return Ok(json_reply_close(
                StatusCode::PAYLOAD_TOO_LARGE,
                br#"{"error":"request body too large"}"#,
            ));
        }
    }

    let body_bytes: Bytes = match tokio::time::timeout(
        state.read_timeout,
        Limited::new(incoming_body, MAX_REQUEST_BODY_BYTES).collect(),
    )
    .await
    {
        Ok(Ok(c)) => c.to_bytes(),
        Ok(Err(e)) => {
            if e.downcast_ref::<http_body_util::LengthLimitError>().is_some() {
                return Ok(json_reply_close(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    br#"{"error":"request body too large"}"#,
                ));
            }
            return Ok(json_reply_close(
                StatusCode::BAD_REQUEST,
                br#"{"error":"failed reading request body"}"#,
            ));
        }
        Err(_) => {
            return Ok(json_reply_close(
                StatusCode::REQUEST_TIMEOUT,
                br#"{"error":"request body timeout"}"#,
            ));
        }
    };

    // Start request tracking in feed.
    let rid = next_request_id();
    let ua: String = parts
        .headers
        .get(http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .chars()
        .take(64)
        .collect();
    let client_ip_str = client_ip.to_string();
    let inflight_snap = state.router.inflight_snapshot();
    let (mode, n_val) = state.cluster.layout_mode_n();

    state.feed.begin(
        &rid,
        serde_json::json!({
            "id": rid,
            "ts_start": ts_start,
            "method": method.as_str(),
            "path": path,
            "phase": "routing",
            "bytes_in": body_bytes.len() as u64,
            "group": Value::Null,
            "key": Value::Null,
            "client": client_ip_str,
            "ua": ua,
        }),
    );

    struct FeedCleanupGuard {
        feed: Arc<dyn FeedApi>,
        stats_store: Option<Arc<StatsStore>>,
        rid: String,
        active: bool,
    }
    impl Drop for FeedCleanupGuard {
        fn drop(&mut self) {
            if self.active {
                self.feed.end(&self.rid);
                if let Some(ref st) = self.stats_store {
                    st.cancel_request(&self.rid);
                }
            }
        }
    }
    let mut feed_guard = FeedCleanupGuard {
        feed: Arc::clone(&state.feed),
        stats_store: state.stats_store.clone(),
        rid: rid.clone(),
        active: true,
    };

    let (key, messages, mut decoded_req) = if method == Method::POST {
        parse_request(&body_bytes)
    } else {
        (None, None, None)
    };
    let mut body_bytes = body_bytes;
    if method == Method::POST {
        let wants_live = decoded_req
            .as_ref()
            .and_then(|v| v.get("model"))
            .and_then(Value::as_str)
            .is_some_and(is_live_model_alias);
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
    }
    let key_hash = key.as_deref().map(sha256_prefix16);
    let req_meta = extract_request_meta(&parts.headers, decoded_req.as_ref(), key_hash.as_deref());
    let tail_str = if method == Method::POST {
        let t = state
            .feed
            .extract_prompt_tail(decoded_req.as_ref(), state.prompt_tail_chars);
        let mut patch = serde_json::json!({"prompt_tail": t});
        if let Some(obj) = patch.as_object_mut() {
            if let Some(ref m) = req_meta.model {
                obj.insert("model".into(), Value::from(m.as_str()));
            }
            if let Some(ref sw) = req_meta.swarm {
                obj.insert("swarm".into(), Value::from(sw.as_str()));
            }
            if let Some(ref mb) = req_meta.member {
                obj.insert("member".into(), Value::from(mb.as_str()));
            }
            if let Some(ref r) = req_meta.repo {
                obj.insert("repo".into(), Value::from(r.as_str()));
            }
            if let Some(ref t) = req_meta.conv_title {
                obj.insert("conv_title".into(), Value::from(t.as_str()));
            }
            if let Some(turns) = req_meta.turns {
                obj.insert("turns".into(), Value::from(turns));
            }
            if let Some(req_obj) = decoded_req.as_ref().and_then(Value::as_object) {
                let max_tok = req_obj
                    .get("max_tokens")
                    .or_else(|| req_obj.get("max_completion_tokens"))
                    .or_else(|| req_obj.get("max_output_tokens"))
                    .and_then(Value::as_u64)
                    .filter(|&v| v > 0);
                if let Some(mt) = max_tok {
                    obj.insert("max_tokens".into(), Value::from(mt));
                }
            }
            if GENERATION_PATHS.contains(&path.as_str()) && !body_bytes.is_empty() {
                obj.insert(
                    "prompt_tokens_est".into(),
                    Value::from(body_bytes.len().div_ceil(4) as u64),
                );
            }
        }
        state.feed.update(&rid, patch);
        t
    } else {
        None
    };

    let pin_group = parts
        .headers
        .get(PIN_GROUP_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    if let Some(ref pg) = pin_group {
        if !state.router.has_backend(pg) {
            let reply_bytes = br#"{"error":"unknown pinned group"}"#;
            let dur_ms = (state.router.now() - t_req_start) * 1000.0;
            let mut entry = build_log_entry(
                &rid,
                method.as_str(),
                &client_ip_str,
                &ua,
                ts_start,
                unix_now_s(),
                None,
                None,
                dur_ms,
                dur_ms,
                Some(400),
                true,
                false,
                false,
                body_bytes.len() as u64,
                reply_bytes.len() as u64,
                &path,
                key_hash.as_deref(),
                None,
                None,
                &inflight_snap,
                false,
                Some("unknown pinned group"),
                None,
                &mode,
                n_val,
                0,
                "none",
                None,
            );
            if let Some(obj) = entry.as_object_mut() {
                obj.insert(
                    "prompt_tail".into(),
                    tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                );
            }
            finalize_request_record(
                state.feed.as_ref(),
                state.stats_store.as_deref(),
                &rid,
                entry,
                &req_meta,
                None,
                method == Method::POST,
            );
            feed_guard.active = false;
            return Ok(json_reply(StatusCode::BAD_REQUEST, reply_bytes));
        }
    }

    if let Some(ref kh) = key_hash {
        state.feed.update(&rid, serde_json::json!({"key": kh}));
    }

    let is_chat = method == Method::POST && path == "/v1/chat/completions";
    let is_generation = method == Method::POST && GENERATION_PATHS.contains(&path.as_str());
    let prompt_tokens = if is_generation {
        body_bytes.len().div_ceil(4)
    } else {
        0
    };
    let variant = if is_generation {
        chat_cache_variant(&body_bytes)
    } else {
        Default::default()
    };

    let home = pin_group
        .clone()
        .or_else(|| key.as_deref().and_then(|k| state.router.sticky_home(k)));
    // Judged live on every pick (before admission AND under the held route slot):
    // re-peeks the current committed branch so concurrent advances cannot authorize stale credit.
    let uncached_now = || match (is_generation && is_chat, key.as_deref(), messages.as_deref()) {
        (true, Some(k), Some(msgs)) => match state.router.peek_session(k, msgs, Some(&variant)) {
            Some(live_sid) => state.router.uncached_for_home(
                state.cluster.as_ref(),
                home.as_deref(),
                k,
                &live_sid,
                prompt_tokens,
            ),
            None => prompt_tokens,
        },
        (true, Some(k), None) => state.router.uncached_for_home(
            state.cluster.as_ref(),
            home.as_deref(),
            k,
            k,
            prompt_tokens,
        ),
        _ => prompt_tokens,
    };
    let uncached_est = uncached_now();

    if method == Method::GET && path == "/v1/models" && pin_group.is_none() {
        if let Some(ref sc) = state.sidecar {
            if sc.enabled() {
                let auth_hdr = parts
                    .headers
                    .get(http::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok());
                if let Some(merged) = sc.merged_models_json(auth_hdr).await {
                    return Ok(json_value_reply(StatusCode::OK, &merged));
                }
            }
        }
    }

    let sidecar_model: Option<String> = if method == Method::POST {
        req_meta.model.as_deref().and_then(|m| {
            state
                .sidecar
                .as_ref()
                .filter(|sc| sc.is_sidecar_model(m))
                .map(|_| m.to_string())
        })
    } else {
        None
    };

    // Wait for cluster admission if switching is active (Primary DS4.1 only).
    let mut initial_wait_still_reserved = false;
    let mut held_ms = if is_generation && sidecar_model.is_none() {
        state
            .feed
            .update(&rid, serde_json::json!({"phase": "queued"}));
        let t_wait = state.router.now();
        let (cancel_rx, _cancel_guard) = spawn_client_gone_monitor(peek_stream.as_ref());
        match state
            .cluster
            .wait_admission_for(
                home.as_deref(),
                prompt_tokens,
                uncached_est,
                None,
                cancel_rx,
                Duration::from_secs(120),
            )
            .await
        {
            Ok(ms) => {
                initial_wait_still_reserved = home
                    .as_deref()
                    .is_some_and(|h| state.cluster.is_home_reserved(h));
                ms
            }
            Err(reason) => {
                let err_body = serde_json::to_vec(
                    &serde_json::json!({"error": "no backend reachable", "reason": reason}),
                )
                .unwrap_or_default();
                let dur_ms = (state.router.now() - t_wait) * 1000.0;
                let total_ms = (state.router.now() - t_req_start) * 1000.0;
                let client_gone = reason == "client_gone";
                state.router.record(
                    None,
                    true,
                    None,
                    Some(dur_ms),
                    body_bytes.len() as u64,
                    err_body.len() as u64,
                    None,
                );
                let mut entry = build_log_entry(
                    &rid,
                    method.as_str(),
                    &client_ip_str,
                    &ua,
                    ts_start,
                    unix_now_s(),
                    None,
                    None,
                    dur_ms,
                    total_ms,
                    Some(503),
                    true,
                    false,
                    client_gone,
                    body_bytes.len() as u64,
                    err_body.len() as u64,
                    &path,
                    key_hash.as_deref(),
                    None,
                    None,
                    &inflight_snap,
                    false,
                    Some(&reason),
                    None,
                    &mode,
                    n_val,
                    dur_ms.max(0.0).round() as u64,
                    "none",
                    None,
                );
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert(
                        "prompt_tail".into(),
                        tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                    );
                }
                finalize_request_record(
                    state.feed.as_ref(),
                    state.stats_store.as_deref(),
                    &rid,
                    entry,
                    &req_meta,
                    None,
                    method == Method::POST,
                );
                feed_guard.active = false;
                return Ok(Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .header(http::header::RETRY_AFTER, "1")
                    .header(http::header::CONTENT_LENGTH, err_body.len().to_string())
                    .body(full_body(Bytes::from(err_body)))
                    .expect("valid 503"));
            }
        }
    } else {
        0
    };

    if is_generation && sidecar_model.is_none() {
        if let Some(ref sc) = state.sidecar {
            if sc.enabled() {
                let _ = sc
                    .ensure_primary_available(&state.router, pin_group.as_deref())
                    .await;
            }
        }
    }

    let mut t0 = state.router.now();
    let mut skip: HashSet<String> = HashSet::new();
    let mut sticky_prev: Option<BackendSpec> = None;
    let mut route_claim = RouteClaimGuard::new(Arc::clone(&state.router), key.clone());
    let mut first_route = true;
    let mut last_refusal: Option<(BackendSpec, HeaderMap, Bytes)> = None;
    let mut can_fetch = is_chat && sidecar_model.is_none();
    let mut moved_from: Option<String> = None;
    let mut fetch_note = String::from("none");
    let mut fetch_ms: Option<f64> = None;
    let mut gen_guard: Option<GenerationGuard> = if is_generation && sidecar_model.is_none() {
        Some(state.router.generation_guard())
    } else {
        None
    };
    let mut key_guard: Option<KeyRequestGuard> = None;
    let mut recovery_zero_retries: usize = 0;
    let mut recovery_attempts: usize = 0;
    let mut reserved_rewaits: usize = 0;

    loop {
        let mut sidecar_guard: Option<SidecarInflightGuard> = None;
        let (backend, inflight_guard, prev) = if let Some(ref sc_model) = sidecar_model {
            let sc = state.sidecar.as_ref().expect("sidecar present");
            state
                .feed
                .update(&rid, serde_json::json!({"phase": "switching"}));
            match sc
                .acquire_for_sidecar(
                    &state.router,
                    state.cluster.as_ref(),
                    sc_model,
                    key.as_deref(),
                    pin_group.as_deref(),
                )
                .await
            {
                Ok((spec, sg)) => {
                    sidecar_guard = Some(sg);
                    let ig = InflightGuardDisarmer::new(
                        None,
                        Arc::clone(&state.router),
                        spec.name.clone(),
                    );
                    (spec, ig, None)
                }
                Err(reason) => {
                    let err_bytes = serde_json::to_vec(
                        &serde_json::json!({"error": "sidecar unavailable", "reason": reason}),
                    )
                    .unwrap_or_default();
                    let now = state.router.now();
                    let dur_ms = (now - t0) * 1000.0;
                    let total_ms = (now - t_req_start) * 1000.0;
                    state.router.record(
                        None,
                        true,
                        None,
                        Some(dur_ms),
                        body_bytes.len() as u64,
                        err_bytes.len() as u64,
                        None,
                    );
                    let mut entry = build_log_entry(
                        &rid,
                        method.as_str(),
                        &client_ip_str,
                        &ua,
                        ts_start,
                        unix_now_s(),
                        None,
                        None,
                        dur_ms,
                        total_ms,
                        Some(503),
                        true,
                        false,
                        false,
                        body_bytes.len() as u64,
                        err_bytes.len() as u64,
                        &path,
                        key_hash.as_deref(),
                        None,
                        None,
                        &inflight_snap,
                        false,
                        Some(&reason),
                        None,
                        &mode,
                        n_val,
                        held_ms,
                        "none",
                        None,
                    );
                    if let Some(obj) = entry.as_object_mut() {
                        obj.insert(
                            "prompt_tail".into(),
                            tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                        );
                    }
                    finalize_request_record(
                        state.feed.as_ref(),
                        state.stats_store.as_deref(),
                        &rid,
                        entry,
                        &req_meta,
                        None,
                        method == Method::POST,
                    );
                    feed_guard.active = false;
                    return Ok(Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .header(http::header::CONTENT_TYPE, "application/json")
                        .header(http::header::RETRY_AFTER, "2")
                        .header(http::header::CONTENT_LENGTH, err_bytes.len().to_string())
                        .body(full_body(Bytes::from(err_bytes)))
                        .expect("valid 503"));
                }
            }
        } else {
            if is_generation
                && skip.is_empty()
                && !initial_wait_still_reserved
                && reserved_rewaits < 1
                && home
                    .as_deref()
                    .is_some_and(|h| state.cluster.is_home_reserved(h))
            {
                reserved_rewaits += 1;
                gen_guard = None;
                let t_rewait = state.router.now();
                let (cancel_rx, _cancel_guard) = spawn_client_gone_monitor(peek_stream.as_ref());
                match state
                    .cluster
                    .wait_admission_for(
                        home.as_deref(),
                        prompt_tokens,
                        uncached_now(),
                        None,
                        cancel_rx,
                        Duration::from_secs(120),
                    )
                    .await
                {
                    Ok(ms) => {
                        held_ms = held_ms.saturating_add(ms);
                        t0 = state.router.now();
                        continue;
                    }
                    Err(reason) => {
                        let err_body = serde_json::to_vec(
                            &serde_json::json!({"error": "no backend reachable", "reason": reason}),
                        )
                        .unwrap_or_default();
                        let wait_ms = (state.router.now() - t_rewait) * 1000.0;
                        let total_ms = (state.router.now() - t_req_start) * 1000.0;
                        let client_gone = reason == "client_gone";
                        held_ms = held_ms.saturating_add(wait_ms.max(0.0).round() as u64);
                        state.router.record(
                            None,
                            true,
                            None,
                            Some(wait_ms),
                            body_bytes.len() as u64,
                            err_body.len() as u64,
                            None,
                        );
                        let mut entry = build_log_entry(
                            &rid,
                            method.as_str(),
                            &client_ip_str,
                            &ua,
                            ts_start,
                            unix_now_s(),
                            None,
                            None,
                            wait_ms,
                            total_ms,
                            Some(503),
                            true,
                            false,
                            client_gone,
                            body_bytes.len() as u64,
                            err_body.len() as u64,
                            &path,
                            key_hash.as_deref(),
                            None,
                            None,
                            &inflight_snap,
                            false,
                            Some(&reason),
                            None,
                            &mode,
                            n_val,
                            held_ms,
                            "none",
                            None,
                        );
                        if let Some(obj) = entry.as_object_mut() {
                            obj.insert(
                                "prompt_tail".into(),
                                tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                            );
                        }
                        finalize_request_record(
                            state.feed.as_ref(),
                            state.stats_store.as_deref(),
                            &rid,
                            entry,
                            &req_meta,
                            None,
                            method == Method::POST,
                        );
                        feed_guard.active = false;
                        return Ok(Response::builder()
                            .status(StatusCode::SERVICE_UNAVAILABLE)
                            .header(http::header::CONTENT_TYPE, "application/json")
                            .header(http::header::RETRY_AFTER, "1")
                            .header(http::header::CONTENT_LENGTH, err_body.len().to_string())
                            .body(full_body(Bytes::from(err_body)))
                            .expect("valid 503"));
                    }
                }
            }
        if key_guard.is_none() {
            if let Some(ref k) = key {
                state.cluster.begin_key_request(k, is_chat);
                key_guard = Some(KeyRequestGuard {
                    cluster: Arc::clone(&state.cluster),
                    key: k.clone(),
                });
            }
        }
        if is_generation && gen_guard.is_none() {
            gen_guard = Some(state.router.generation_guard());
        }
        let strict_live = last_refusal.is_some();
        // Cap and credit are read together, before the pick, under the slot, and again once
        // the branch SID is claimed so a concurrent ancestor claim cannot authorize stale credit.
        let barred = || {
            let mut out = if is_generation {
                let uncached_live = uncached_now();
                state
                    .cluster
                    .barred_backends(home.as_deref(), prompt_tokens, uncached_live, None)
            } else {
                Vec::new()
            };
            if let Some(ref sc) = state.sidecar {
                if sc.enabled() {
                    for name in sc.barred_for_primary() {
                        if !out.contains(&name) {
                            out.push(name);
                        }
                    }
                }
            }
            out
        };
        let (chosen, prev, next_claim, before_gen) = state.router.pick_route_for_request(
            key.as_deref(),
            &skip,
            strict_live,
            pin_group.as_deref(),
            state.cluster.as_ref(),
            &barred,
            is_chat,
        );
        route_claim.chain(next_claim, before_gen);
        if first_route {
            sticky_prev = prev.clone();
            first_route = false;
        }
        if moved_from.is_none() {
            if let (Some(ref sp), Some(ref ch)) = (&sticky_prev, &chosen) {
                if sp.name != ch.name {
                    moved_from = Some(sp.name.clone());
                }
            }
        }

        let Some(backend) = chosen else {
            if let Some((rb, rhdrs, rbody)) = last_refusal {
                route_claim.revert_now();
                state.router.proxied(&rb.name);
                state.router.status(&rb.name, 400);
                let now = state.router.now();
                let ttfb_ms = (now - t0) * 1000.0;
                let dur_ms = ttfb_ms;
                let total_ms = (now - t_req_start) * 1000.0;
                state.router.record(
                    Some(&rb.name),
                    true,
                    Some(ttfb_ms),
                    Some(dur_ms),
                    body_bytes.len() as u64,
                    rbody.len() as u64,
                    None,
                );
                let mut utail = UsageTail::new(false);
                utail.feed(&rbody);
                let usage = utail.usage();
                let mut entry = build_log_entry(
                    &rid,
                    method.as_str(),
                    &client_ip_str,
                    &ua,
                    ts_start,
                    unix_now_s(),
                    Some(ttfb_ms),
                    None,
                    dur_ms,
                    total_ms,
                    Some(400),
                    true,
                    false,
                    false,
                    body_bytes.len() as u64,
                    rbody.len() as u64,
                    &path,
                    key_hash.as_deref(),
                    Some(&rb.name),
                    None,
                    &inflight_snap,
                    true,
                    None,
                    usage.as_ref(),
                    &mode,
                    n_val,
                    held_ms,
                    &fetch_note,
                    fetch_ms,
                );
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert(
                        "prompt_tail".into(),
                        tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                    );
                }
                finalize_request_record(
                    state.feed.as_ref(),
                    state.stats_store.as_deref(),
                    &rid,
                    entry,
                    &req_meta,
                    usage.as_ref(),
                    method == Method::POST,
                );
                feed_guard.active = false;
                return Ok(build_buffered_response(
                    StatusCode::BAD_REQUEST,
                    &rhdrs,
                    &rb.name,
                    rbody,
                    false,
                ));
            }

            let mut failure_reason: Option<String> = None;
            let mut client_gone = false;
            if is_generation
                && pin_group.is_none()
                && skip.is_empty()
                && state.cluster.should_hold_recovery()
            {
                key_guard = None;
                gen_guard = None;
                let (cancel_rx, _cancel_guard) = spawn_client_gone_monitor(peek_stream.as_ref());
                match state.cluster.wait_recovery(cancel_rx).await {
                    Ok(ms) => {
                        held_ms = held_ms.saturating_add(ms);
                        recovery_attempts += 1;
                        if ms == 0 {
                            recovery_zero_retries += 1;
                        } else {
                            recovery_zero_retries = 0;
                        }
                        if recovery_zero_retries <= 2 && recovery_attempts <= 3 {
                            t0 = state.router.now();
                            continue;
                        }
                    }
                    Err(reason) if reason == "no_recovery" => {}
                    Err(reason) => {
                        client_gone = reason == "client_gone";
                        failure_reason = Some(reason);
                    }
                }
            }

            let err_bytes = match failure_reason {
                Some(ref r) => serde_json::to_vec(
                    &serde_json::json!({"error": "no backend reachable", "reason": r}),
                )
                .unwrap_or_else(|_| br#"{"error":"no backend reachable"}"#.to_vec()),
                None => br#"{"error":"no backend reachable"}"#.to_vec(),
            };
            let now = state.router.now();
            let dur_ms = (now - t0) * 1000.0;
            let total_ms = (now - t_req_start) * 1000.0;
            state.router.record(
                None,
                true,
                None,
                Some(dur_ms),
                body_bytes.len() as u64,
                err_bytes.len() as u64,
                None,
            );
            let mut entry = build_log_entry(
                &rid,
                method.as_str(),
                &client_ip_str,
                &ua,
                ts_start,
                unix_now_s(),
                None,
                None,
                dur_ms,
                total_ms,
                Some(503),
                true,
                false,
                client_gone,
                body_bytes.len() as u64,
                err_bytes.len() as u64,
                &path,
                key_hash.as_deref(),
                None,
                moved_from.as_deref(),
                &inflight_snap,
                false,
                failure_reason.as_deref(),
                None,
                &mode,
                n_val,
                held_ms,
                &fetch_note,
                fetch_ms,
            );
            if let Some(obj) = entry.as_object_mut() {
                obj.insert(
                    "prompt_tail".into(),
                    tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                );
            }
            finalize_request_record(
                state.feed.as_ref(),
                state.stats_store.as_deref(),
                &rid,
                entry,
                &req_meta,
                None,
                method == Method::POST,
            );
            feed_guard.active = false;

            let mut rb = Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .header(http::header::CONTENT_TYPE, "application/json")
                .header(http::header::CONTENT_LENGTH, err_bytes.len().to_string());
            if is_generation {
                rb = rb.header(http::header::RETRY_AFTER, "1");
            }
            return Ok(rb
                .body(full_body(Bytes::from(err_bytes)))
                .expect("valid 503"));
        };

        // RAII inflight guard for the slot already acquired by pick_route_with_cluster!
        let inflight_guard = InflightGuardDisarmer::new(
            Some(state.router.wrap_acquired_inflight(&backend.name)),
            Arc::clone(&state.router),
            backend.name.clone(),
        );
        (backend, inflight_guard, prev)
        };
        // After admission and route pick, resolve/allocate the branch ID and hold an RAII
        // in-flight branch guard that releases automatically on retry, refusal, error, or EOF.
        let (session_id, mut branch_guard): (Option<String>, Option<crate::router::InflightBranchGuard>) = if sidecar_model.is_some() {
            (key.clone(), None)
        } else {
        match (
            is_chat,
            key.as_deref(),
            messages.as_deref(),
        ) {
            (true, Some(k), Some(msgs)) => {
                let (sid, g) =
                    state
                        .router
                        .claim_branch_for_backend(k, msgs, Some(&variant), &backend.name);
                (Some(sid), Some(g))
            }
            (true, Some(k), None) => {
                let g = state.router.acquire_inflight_branch(k, k, &backend.name);
                (Some(k.to_string()), Some(g))
            }
            (_, Some(k), _) => (Some(k.to_string()), None),
            _ => (None, None),
        }
        };
        // Re-check prompt cap against the actual claimed SID under both the held route slot and
        // branch guard so a concurrent branch claiming the ancestor cannot authorize stale credit.
        if is_generation && is_chat && sidecar_model.is_none() {
            if let (Some(k), Some(sid)) = (key.as_deref(), session_id.as_deref()) {
                let uncached_claimed = state.router.uncached_for_home(
                    state.cluster.as_ref(),
                    home.as_deref(),
                    k,
                    sid,
                    prompt_tokens,
                );
                if state
                    .cluster
                    .barred_backends(home.as_deref(), prompt_tokens, uncached_claimed, None)
                    .contains(&backend.name)
                {
                    drop(branch_guard);
                    drop(inflight_guard);
                    route_claim.revert_now();
                    skip.insert(backend.name.clone());
                    continue;
                }
            }
        }

        // Peer KV-cache fetch when moving sticky key off a previous backend.
        if can_fetch {
            if let (Some(k), Some(ref src)) = (key.as_deref(), &prev) {
                if src.name != backend.name && state.cluster.fetch_enabled() {
                    let sid = state.router.fetch_sid_for_messages(
                        k,
                        session_id.as_deref(),
                        messages.as_deref(),
                        Some(&variant),
                        Some(&src.name),
                    );
                    let credit = state.router.prompt_credit(k, &sid, &src.box_name);
                    let auth_hdrs = build_fetch_auth_headers(
                        &parts.headers,
                        &rid,
                        client_ip,
                        state.router.api_key(),
                    );
                    let (mut fetch_cancel_rx, _fetch_monitor_guard) =
                        spawn_client_gone_monitor(peek_stream.as_ref());
                    let fetch_res = tokio::select! {
                        biased;
                        res = state.cluster.peer_fetch(k, &sid, src, &backend, &auth_hdrs) => Some(res),
                        _ = async {
                            if let Some(rx) = fetch_cancel_rx.as_mut() {
                                let _ = rx.await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        }, if fetch_cancel_rx.is_some() => None,
                    };
                    drop(_fetch_monitor_guard);
                    let Some(maybe_res) = fetch_res else {
                        let now = state.router.now();
                        let dur_ms = (now - t0) * 1000.0;
                        let total_ms = (now - t_req_start) * 1000.0;
                        state.router.record(
                            Some(&backend.name),
                            true,
                            None,
                            Some(dur_ms),
                            body_bytes.len() as u64,
                            0,
                            None,
                        );
                        let mut entry = build_log_entry(
                            &rid,
                            method.as_str(),
                            &client_ip_str,
                            &ua,
                            ts_start,
                            unix_now_s(),
                            None,
                            None,
                            dur_ms,
                            total_ms,
                            None,
                            true,
                            false,
                            true,
                            body_bytes.len() as u64,
                            0,
                            &path,
                            key_hash.as_deref(),
                            Some(&backend.name),
                            moved_from.as_deref(),
                            &inflight_snap,
                            false,
                            Some("client_gone"),
                            None,
                            &mode,
                            n_val,
                            held_ms,
                            "cancelled",
                            None,
                        );
                        if let Some(obj) = entry.as_object_mut() {
                            obj.insert(
                                "prompt_tail".into(),
                                tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                            );
                        }
                        finalize_request_record(
                            state.feed.as_ref(),
                            state.stats_store.as_deref(),
                            &rid,
                            entry,
                            &req_meta,
                            None,
                            method == Method::POST,
                        );
                        feed_guard.active = false;
                        drop(inflight_guard);
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "client disconnected during peer fetch",
                        ));
                    };
                    if let Some(res) = maybe_res {
                        fetch_ms = Some(res.total_ms);
                        if res.ok {
                            fetch_note = "imported".to_string();
                            if let Some(cr) = credit {
                                state.router.remember_imported_prompt(
                                    k,
                                    &sid,
                                    &src.box_name,
                                    &backend.box_name,
                                    cr,
                                );
                            }
                        } else if res.outcome.starts_with("skipped:") {
                            fetch_note = res.outcome.clone();
                        } else {
                            fetch_note = format!("failed:{}", res.stage.as_deref().unwrap_or("fetch"));
                        }
                    }
                }
            }
        }
        if let Some(ref src) = prev {
            if src.name != backend.name {
                let (live_mode, live_n) = state.cluster.layout_mode_n();
                let snap = state.router.route_debug_snapshot(state.cluster.as_ref());
                crate::util::emit_structured_log(&serde_json::json!({
                    "ts": unix_now_s(),
                    "event": "route_move",
                    "rid": rid,
                    "key": key_hash,
                    "src": src.name,
                    "dst": backend.name,
                    "fetch": fetch_note,
                    "fetch_ms": fetch_ms,
                    "held_ms": held_ms,
                    "mode": live_mode,
                    "N": live_n,
                    "src_admits": state.cluster.admits(&src.name),
                    "src_reserved": state.cluster.is_home_reserved(&src.name),
                    "snapshot": snap,
                }));
            }
        }
        can_fetch = false;

        // Connect to backend with CONNECT_S timeout.
        if backend.scheme != "http" {
            state
                .router
                .failed(&backend.name, format!("unsupported scheme: {}", backend.scheme));
            skip.insert(backend.name.clone());
            drop(inflight_guard);
            continue;
        }

        let addr = backend.addr();
        let connect_res = tokio::time::timeout(
            Duration::from_secs_f64(CONNECT_S),
            TcpStream::connect(&addr),
        )
        .await;
        let connected = match connect_res {
            Ok(dialed) => dialed.map_err(|e| format!("connect: {e}")),
            Err(_) => Err(format!("connect: timed out after {CONNECT_S}s")),
        };
        let stream = match connected {
            Ok(s) => {
                let _ = s.set_nodelay(true);
                s
            }
            Err(error) => {
                if sidecar_model.is_some() {
                    drop(sidecar_guard);
                    drop(inflight_guard);
                    let err_bytes = serde_json::to_vec(
                        &serde_json::json!({"error": format!("sidecar {} connect failed: {error}", backend.name)}),
                    )
                    .unwrap_or_default();
                    return Ok(json_reply(StatusCode::BAD_GATEWAY, &err_bytes));
                }
                state.router.failed(&backend.name, error);
                skip.insert(backend.name.clone());
                drop(inflight_guard);
                continue;
            }
        };

        let handshake = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await;
        let (mut sender, conn) = match handshake {
            Ok(parts) => parts,
            Err(e) => {
                if sidecar_model.is_some() {
                    drop(sidecar_guard);
                    drop(inflight_guard);
                    let err_bytes = serde_json::to_vec(
                        &serde_json::json!({"error": format!("sidecar {} handshake failed: {}", backend.name, crate::util::error_chain(&e))}),
                    )
                    .unwrap_or_default();
                    return Ok(json_reply(StatusCode::BAD_GATEWAY, &err_bytes));
                }
                state
                    .router
                    .failed(&backend.name, format!("http handshake: {}", crate::util::error_chain(&e)));
                skip.insert(backend.name.clone());
                drop(inflight_guard);
                continue;
            }
        };
        struct ConnAbortGuard {
            handle: Option<tokio::task::JoinHandle<()>>,
        }
        impl ConnAbortGuard {
            fn take(mut self) -> Option<tokio::task::JoinHandle<()>> {
                self.handle.take()
            }
        }
        impl Drop for ConnAbortGuard {
            fn drop(&mut self) {
                if let Some(h) = self.handle.take() {
                    h.abort();
                }
            }
        }
        let upstream_conn_guard = ConnAbortGuard {
            handle: Some(tokio::spawn(async move {
                let _ = conn.await;
            })),
        };

        // Build outgoing request headers (stripping static + RFC 9110 dynamic Connection hop headers).
        let path_and_query = parts
            .uri
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or(path.as_str());
        let conn_hops = connection_hop_headers(&parts.headers);
        let mut req_builder = Request::builder()
            .method(method.clone())
            .uri(path_and_query)
            .header(http::header::HOST, &addr);

        let mut has_auth = false;
        for (hk, hv) in &parts.headers {
            let lower = hk.as_str().to_ascii_lowercase();
            if is_hop_header(&lower) || conn_hops.contains(&lower) || lower == "x-ds41-request-id" {
                continue;
            }
            if lower == "authorization" || lower == "x-api-key" {
                has_auth = true;
            }
            req_builder = req_builder.header(hk, hv);
        }

        if !has_auth && is_loopback_ip(client_ip) {
            if let Some(api_key) = state.router.api_key() {
                if let Ok(hv) = HeaderValue::from_str(&format!("Bearer {api_key}")) {
                    req_builder = req_builder.header(http::header::AUTHORIZATION, hv);
                }
            }
        }

        if let (Some(k), true) = (key.as_deref(), is_chat) {
            let sid = session_id.as_deref().unwrap_or(k);
            if let Ok(hv) = HeaderValue::from_str(sid) {
                req_builder = req_builder.header(SESSION_KEY_HEADER, hv);
            }
        }

        if let Ok(hv) = HeaderValue::from_str(&rid) {
            req_builder = req_builder.header(REQUEST_ID_HEADER, hv);
        }
        state
            .feed
            .update(&rid, serde_json::json!({"group": backend.name, "phase": "prefilling"}));

        if !body_bytes.is_empty() {
            req_builder = req_builder.header(http::header::CONTENT_LENGTH, body_bytes.len().to_string());
        } else if method == Method::POST {
            req_builder = req_builder.header(http::header::CONTENT_LENGTH, "0");
        }

        let out_req = match req_builder.body(Full::new(body_bytes.clone())) {
            Ok(r) => r,
            Err(_) => {
                drop(inflight_guard);
                return Ok(json_reply_close(
                    StatusCode::BAD_REQUEST,
                    br#"{"error":"invalid request"}"#,
                ));
            }
        };

        // Upstream request sent; durable checkpoint + demand commit happens in on_finish on 2xx.

        // Wait for upstream response headers with read_timeout, cancelling immediately if client disconnects.
        // Guard records `client_gone: true` both if `peek_client_gone` fires first AND if Hyper drops
        // this request future directly on client TCP EOF.
        struct PrefillCancelGuard<F: FnOnce()> {
            on_cancel: Option<F>,
        }
        impl<F: FnOnce()> PrefillCancelGuard<F> {
            fn disarm(&mut self) {
                self.on_cancel = None;
            }
        }
        impl<F: FnOnce()> Drop for PrefillCancelGuard<F> {
            fn drop(&mut self) {
                if let Some(f) = self.on_cancel.take() {
                    f();
                }
            }
        }

        let record_prefill_client_gone = {
            let router_c = Arc::clone(&state.router);
            let feed_c = Arc::clone(&state.feed);
            let stats_store_c = state.stats_store.clone();
            let req_meta_c = req_meta.clone();
            let rid_c = rid.clone();
            let method_str = method.as_str().to_string();
            let client_ip_c = client_ip_str.clone();
            let ua_c = ua.clone();
            let path_c = path.clone();
            let key_hash_c = key_hash.clone();
            let backend_name = backend.name.clone();
            let moved_from_c = moved_from.clone();
            let inflight_snap_c = inflight_snap.clone();
            let mode_c = mode.clone();
            let fetch_note_c = fetch_note.clone();
            let tail_str_c = tail_str.clone();
            let bytes_in_len = body_bytes.len() as u64;
            let is_post = method == Method::POST;
            move || {
                let now = router_c.now();
                let dur_ms = (now - t0) * 1000.0;
                let total_ms = (now - t_req_start) * 1000.0;
                router_c.record(
                    Some(&backend_name),
                    true,
                    None,
                    Some(dur_ms),
                    bytes_in_len,
                    0,
                    None,
                );
                let mut entry = build_log_entry(
                    &rid_c,
                    &method_str,
                    &client_ip_c,
                    &ua_c,
                    ts_start,
                    unix_now_s(),
                    None,
                    None,
                    dur_ms,
                    total_ms,
                    None,
                    true,
                    false,
                    true,
                    bytes_in_len,
                    0,
                    &path_c,
                    key_hash_c.as_deref(),
                    Some(&backend_name),
                    moved_from_c.as_deref(),
                    &inflight_snap_c,
                    false,
                    Some("client_gone"),
                    None,
                    &mode_c,
                    n_val,
                    held_ms,
                    &fetch_note_c,
                    fetch_ms,
                );
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert(
                        "prompt_tail".into(),
                        tail_str_c.map(Value::from).unwrap_or(Value::Null),
                    );
                }
                finalize_request_record(
                    feed_c.as_ref(),
                    stats_store_c.as_deref(),
                    &rid_c,
                    entry,
                    &req_meta_c,
                    None,
                    is_post,
                );
            }
        };
        // Attach serving nodes for power attribution ONLY after branch-cap, connect, and HTTP
        // handshake have succeeded; RAII guard detaches automatically if this attempt retries.
        struct StatsNodesGuard {
            store: Option<Arc<StatsStore>>,
            rid: String,
            armed: bool,
        }
        impl StatsNodesGuard {
            fn disarm(&mut self) {
                self.armed = false;
            }
        }
        impl Drop for StatsNodesGuard {
            fn drop(&mut self) {
                if self.armed {
                    if let Some(ref st) = self.store {
                        st.discard_request_attempt(&self.rid, unix_now_s());
                    }
                }
            }
        }
        let mut stats_nodes_guard = StatsNodesGuard {
            store: state.stats_store.clone(),
            rid: rid.clone(),
            armed: false,
        };
        if let Some(ref st) = state.stats_store {
            let mut nodes = state.cluster.serving_nodes(&backend.name);
            if nodes.is_empty() && !backend.box_name.is_empty() {
                nodes.push(backend.box_name.clone());
            }
            st.attach_request_nodes(&rid, nodes, unix_now_s());
            stats_nodes_guard.armed = true;
        }

        let mut prefill_cancel_guard = PrefillCancelGuard {
            on_cancel: Some(record_prefill_client_gone),
        };

        let (mut prefill_cancel_rx, _prefill_monitor_guard) =
            spawn_client_gone_monitor(peek_stream.as_ref());
        let resp_res = tokio::select! {
            biased;
            res = tokio::time::timeout(state.read_timeout, sender.send_request(out_req)) => Some(res),
            _ = async {
                if let Some(rx) = prefill_cancel_rx.as_mut() {
                    let _ = rx.await;
                } else {
                    std::future::pending::<()>().await;
                }
            }, if prefill_cancel_rx.is_some() => None,
        };
        let Some(resp_res) = resp_res else {
            // Client disconnected while waiting for upstream headers (e.g. during slow prefill).
            drop(sender);
            feed_guard.active = false;
            drop(prefill_cancel_guard);
            drop(inflight_guard);
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "client disconnected before upstream headers",
            ));
        };
        prefill_cancel_guard.disarm();
        drop(_prefill_monitor_guard);
        let upstream_resp = match resp_res {
            Ok(Ok(r)) => r,
            Err(_) => {
                // Read timeout -> 504
                let err_bytes = serde_json::to_vec(
                    &serde_json::json!({"error": format!("group {}: read timeout", backend.name)}),
                )
                .unwrap_or_default();
                state.router.status(&backend.name, 504);
                let now = state.router.now();
                let dur_ms = (now - t0) * 1000.0;
                let total_ms = (now - t_req_start) * 1000.0;
                state.router.record(
                    Some(&backend.name),
                    true,
                    None,
                    Some(dur_ms),
                    body_bytes.len() as u64,
                    err_bytes.len() as u64,
                    None,
                );
                let mut entry = build_log_entry(
                    &rid,
                    method.as_str(),
                    &client_ip_str,
                    &ua,
                    ts_start,
                    unix_now_s(),
                    None,
                    None,
                    dur_ms,
                    total_ms,
                    Some(504),
                    true,
                    false,
                    false,
                    body_bytes.len() as u64,
                    err_bytes.len() as u64,
                    &path,
                    key_hash.as_deref(),
                    Some(&backend.name),
                    moved_from.as_deref(),
                    &inflight_snap,
                    false,
                    None,
                    None,
                    &mode,
                    n_val,
                    held_ms,
                    &fetch_note,
                    fetch_ms,
                );
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert(
                        "prompt_tail".into(),
                        tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                    );
                }
                finalize_request_record(
                    state.feed.as_ref(),
                    state.stats_store.as_deref(),
                    &rid,
                    entry,
                    &req_meta,
                    None,
                    method == Method::POST,
                );
                feed_guard.active = false;
                drop(inflight_guard);
                return Ok(json_reply(StatusCode::GATEWAY_TIMEOUT, &err_bytes));
            }
            Ok(Err(e)) => {
                // Upstream IO/HTTP error after request sent -> 502 (never replay!)
                let err_bytes = serde_json::to_vec(
                    &serde_json::json!({"error": format!("group {}: {e}", backend.name)}),
                )
                .unwrap_or_default();
                state.router.status(&backend.name, 502);
                let now = state.router.now();
                let dur_ms = (now - t0) * 1000.0;
                let total_ms = (now - t_req_start) * 1000.0;
                state.router.record(
                    Some(&backend.name),
                    true,
                    None,
                    Some(dur_ms),
                    body_bytes.len() as u64,
                    err_bytes.len() as u64,
                    None,
                );
                let mut entry = build_log_entry(
                    &rid,
                    method.as_str(),
                    &client_ip_str,
                    &ua,
                    ts_start,
                    unix_now_s(),
                    None,
                    None,
                    dur_ms,
                    total_ms,
                    Some(502),
                    true,
                    false,
                    false,
                    body_bytes.len() as u64,
                    err_bytes.len() as u64,
                    &path,
                    key_hash.as_deref(),
                    Some(&backend.name),
                    moved_from.as_deref(),
                    &inflight_snap,
                    false,
                    None,
                    None,
                    &mode,
                    n_val,
                    held_ms,
                    &fetch_note,
                    fetch_ms,
                );
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert(
                        "prompt_tail".into(),
                        tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                    );
                }
                finalize_request_record(
                    state.feed.as_ref(),
                    state.stats_store.as_deref(),
                    &rid,
                    entry,
                    &req_meta,
                    None,
                    method == Method::POST,
                );
                feed_guard.active = false;
                drop(inflight_guard);
                return Ok(json_reply(StatusCode::BAD_GATEWAY, &err_bytes));
            }
        };

        let status = upstream_resp.status();
        let (up_parts, up_body) = upstream_resp.into_parts();

        // Special handling for 400 (non-HEAD): buffer completely to check memory refusal vs truncated 400.
        if status == StatusCode::BAD_REQUEST && method != Method::HEAD {
            match read_buffered_400(up_parts.headers, up_body, state.read_timeout).await {
                Buffered400::Truncated => {
                    state.router.proxied(&backend.name);
                    state.router.status(&backend.name, 400);
                    state.router.cut(&backend.name);
                    let now = state.router.now();
                    let dur_ms = (now - t0) * 1000.0;
                    let total_ms = (now - t_req_start) * 1000.0;
                    state.router.record(
                        Some(&backend.name),
                        true,
                        None,
                        Some(dur_ms),
                        body_bytes.len() as u64,
                        0,
                        None,
                    );
                    let mut entry = build_log_entry(
                        &rid,
                        method.as_str(),
                        &client_ip_str,
                        &ua,
                        ts_start,
                        unix_now_s(),
                        None,
                        None,
                        dur_ms,
                        total_ms,
                        None,
                        true,
                        true,
                        false,
                        body_bytes.len() as u64,
                        0,
                        &path,
                        key_hash.as_deref(),
                        Some(&backend.name),
                        moved_from.as_deref(),
                        &inflight_snap,
                        false,
                        None,
                        None,
                        &mode,
                        n_val,
                        held_ms,
                        &fetch_note,
                        fetch_ms,
                    );
                    if let Some(obj) = entry.as_object_mut() {
                        obj.insert(
                            "prompt_tail".into(),
                            tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                        );
                    }
                    finalize_request_record(
                        state.feed.as_ref(),
                        state.stats_store.as_deref(),
                        &rid,
                        entry,
                        &req_meta,
                        None,
                        method == Method::POST,
                    );
                    feed_guard.active = false;
                    drop(inflight_guard);
                    // Return Err BEFORE headers commit so hyper aborts the TCP socket immediately.
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "upstream 400 body truncated before headers committed",
                    ));
                }
                Buffered400::Complete { headers, body } => {
                    if is_memory_refusal(&body, false) {
                        state.router.refused(&backend.name);
                        last_refusal = Some((backend.clone(), headers, body));
                        skip.insert(backend.name.clone());
                        drop(inflight_guard);
                        continue;
                    }
                    state.router.proxied(&backend.name);
                    state.router.status(&backend.name, 400);
                    let now = state.router.now();
                    let ttfb_ms = (now - t0) * 1000.0;
                    let dur_ms = ttfb_ms;
                    let total_ms = (now - t_req_start) * 1000.0;
                    state.router.record(
                        Some(&backend.name),
                        true,
                        Some(ttfb_ms),
                        Some(dur_ms),
                        body_bytes.len() as u64,
                        body.len() as u64,
                        None,
                    );
                    let mut utail = UsageTail::new(false);
                    utail.feed(&body);
                    let usage = utail.usage();
                    let mut entry = build_log_entry(
                        &rid,
                        method.as_str(),
                        &client_ip_str,
                        &ua,
                        ts_start,
                        unix_now_s(),
                        Some(ttfb_ms),
                        None,
                        dur_ms,
                        total_ms,
                        Some(400),
                        true,
                        false,
                        false,
                        body_bytes.len() as u64,
                        body.len() as u64,
                        &path,
                        key_hash.as_deref(),
                        Some(&backend.name),
                        moved_from.as_deref(),
                        &inflight_snap,
                        false,
                        None,
                        usage.as_ref(),
                        &mode,
                        n_val,
                        held_ms,
                        &fetch_note,
                        fetch_ms,
                    );
                    if let Some(obj) = entry.as_object_mut() {
                        obj.insert(
                            "prompt_tail".into(),
                            tail_str.clone().map(Value::from).unwrap_or(Value::Null),
                        );
                    }
                    finalize_request_record(
                        state.feed.as_ref(),
                        state.stats_store.as_deref(),
                        &rid,
                        entry,
                        &req_meta,
                        usage.as_ref(),
                        method == Method::POST,
                    );
                    feed_guard.active = false;
                    drop(inflight_guard);
                    return Ok(build_buffered_response(
                        StatusCode::BAD_REQUEST,
                        &headers,
                        &backend.name,
                        body,
                        false,
                    ));
                }
            }
        }

        // All other status codes: stream through RelayBody!
        state.router.proxied(&backend.name);
        state.router.status(&backend.name, status.as_u16());

        let router_c = Arc::clone(&state.router);
        let cluster_c = Arc::clone(&state.cluster);
        let feed_c = Arc::clone(&state.feed);
        let stats_store_c = state.stats_store.clone();
        let mut req_meta_c = req_meta.clone();
        let backend_c = backend.clone();
        let key_c = key.clone();
        let key_hash_c = key_hash.clone();
        let sid_c = session_id.clone();
        let messages_c = messages.clone();
        let variant_c = variant.clone();
        let rid_c = rid.clone();
        let method_str = method.as_str().to_string();
        let path_c = path.clone();
        let client_ip_c = client_ip_str.clone();
        let ua_c = ua.clone();
        let tail_str_c = tail_str.clone();
        let moved_from_c = moved_from.clone();
        let fetch_note_c = fetch_note.clone();
        let bytes_in_len = body_bytes.len() as u64;
        let is_post = method == Method::POST;
        let status_u16 = status.as_u16();
        // Transfer ownership of feed_guard, branch_guard, route_claim, inflight_guard, gen_guard, and key_guard into the streaming finalizer!
        feed_guard.active = false;
        stats_nodes_guard.disarm();
        let held_branch = branch_guard.take();
        let mut held_route_claim = route_claim;
        let held_inflight = inflight_guard.take();
        let held_gen = gen_guard.take();
        let held_key = key_guard.take();
        let mut held_sidecar = sidecar_guard.take();

        let on_finish = Box::new(move |outcome: RelayOutcome| {
            let usage = outcome.tail.usage();
            let stream_refused =
                (200..300).contains(&status_u16) && outcome.tail.is_stream && outcome.tail.has_refusal();
            if let Some(ref mut sg) = held_sidecar {
                if (200..300).contains(&status_u16) && !outcome.was_cut && !stream_refused {
                    sg.mark_succeeded();
                }
            } else if stream_refused {
                router_c.refused(&backend_c.name);
                let drained = router_c.collect_drained_from(cluster_c.as_ref());
                if router_c
                    .rehome_after_refusal(key_c.as_deref(), &backend_c.name, &drained)
                    .is_some()
                {
                    held_route_claim.disarm();
                }
            } else {
                let mut committed_sid = sid_c.clone();
                if (200..300).contains(&status_u16) && !outcome.was_cut {
                    if let Some(ref k) = key_c {
                        router_c.clear_refusals(Some(k));
                        if is_chat {
                            if let Some(ref msgs) = messages_c {
                                let cand = sid_c.as_deref().unwrap_or(k.as_str());
                                let canonical = router_c.commit_session_branch(
                                    k,
                                    cand,
                                    msgs,
                                    Some(&variant_c),
                                    &backend_c.name,
                                );
                                committed_sid = Some(canonical);
                            } else if let Some(ref sid) = sid_c {
                                router_c.commit_non_msg_chat_tag(k, sid, &backend_c.name);
                            }
                            if let Some(ref sid) = committed_sid {
                                router_c.remember_prompt(k, sid, &backend_c.box_name, prompt_tokens);
                            }
                        } else {
                            router_c.confirm_route_claim(Some(k), &backend_c.name);
                        }
                    }
                    held_route_claim.disarm();
                }
                if let Some(ref k) = key_c {
                    router_c.record_key_usage(k, &backend_c.name, usage.as_ref());
                }
            }

            let is_err = status_u16 >= 400 || outcome.was_cut || stream_refused;
            router_c.record(
                Some(&backend_c.name),
                is_err,
                outcome.ttfb_ms,
                Some(outcome.duration_ms),
                bytes_in_len,
                outcome.bytes_out,
                None,
            );

            let total_ms = (router_c.now() - t_req_start) * 1000.0;
            let mut entry = build_log_entry(
                &rid_c,
                &method_str,
                &client_ip_c,
                &ua_c,
                ts_start,
                unix_now_s(),
                outcome.ttfb_ms,
                outcome.ttft_ms,
                outcome.duration_ms,
                total_ms,
                Some(status_u16),
                is_err,
                outcome.was_cut,
                outcome.client_gone,
                bytes_in_len,
                outcome.bytes_out,
                &path_c,
                key_hash_c.as_deref(),
                Some(&backend_c.name),
                moved_from_c.as_deref(),
                &inflight_snap,
                stream_refused,
                None,
                usage.as_ref(),
                &mode,
                n_val,
                held_ms,
                &fetch_note_c,
                fetch_ms,
            );
            if let Some(obj) = entry.as_object_mut() {
                obj.insert(
                    "prompt_tail".into(),
                    tail_str_c.map(Value::from).unwrap_or(Value::Null),
                );
            }
            if req_meta_c.model.is_none() {
                req_meta_c.model = outcome.tail.response_model();
            }
            finalize_request_record(
                feed_c.as_ref(),
                stats_store_c.as_deref(),
                &rid_c,
                entry,
                &req_meta_c,
                usage.as_ref(),
                is_post,
            );
            drop(held_branch);
            drop(held_route_claim);
            drop(held_inflight);
            drop(held_gen);
            drop(held_key);
            drop(held_sidecar);
        });

        let feed_progress = Arc::clone(&state.feed);
        let rid_progress = rid.clone();
        let on_progress = Box::new(move |p: RelayProgress| {
            let mut patch = serde_json::Map::new();
            patch.insert("phase".into(), Value::from(p.phase));
            patch.insert("generated_tokens".into(), Value::from(p.generated_tokens));
            patch.insert("bytes_out".into(), Value::from(p.bytes_out));
            if let Some(ttft) = p.ttft_ms {
                patch.insert("ttft_ms".into(), Value::from((ttft * 10.0).round() / 10.0));
            }
            if let Some(tps) = p.decode_tps {
                patch.insert("decode_tps".into(), Value::from(tps));
            }
            if let Some(pt) = p.prompt_tokens {
                patch.insert("prompt_tokens".into(), Value::from(pt));
            }
            if let Some(ct) = p.cached_tokens {
                patch.insert("cached_tokens".into(), Value::from(ct));
            }
            if let Some(mdl) = p.model {
                patch.insert("model".into(), Value::from(mdl));
            }
            feed_progress.update(&rid_progress, Value::Object(patch));
        });

        let response = start_streaming_relay_with_progress(
            Arc::clone(&state.router),
            backend,
            &up_parts.headers,
            up_body,
            upstream_conn_guard.take(),
            state.read_timeout,
            t0,
            status,
            method == Method::HEAD,
            Some(on_progress),
            on_finish,
        );
        return Ok(response);
    }
}

struct RouteClaimGuard {
    router: Arc<Router>,
    key: Option<String>,
    claim: Option<crate::router::RouteClaim>,
}

impl RouteClaimGuard {
    fn new(router: Arc<Router>, key: Option<String>) -> Self {
        Self {
            router,
            key,
            claim: None,
        }
    }

    fn chain(&mut self, next: Option<crate::router::RouteClaim>, before_gen: Option<u64>) {
        self.claim = crate::router::RouteClaim::chain(self.claim.take(), next, before_gen);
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

struct InflightGuardDisarmer {
    guard: Option<InflightGuard>,
    _router: Arc<Router>,
    _name: String,
}

impl InflightGuardDisarmer {
    fn new(guard: Option<InflightGuard>, router: Arc<Router>, name: String) -> Self {
        Self {
            guard,
            _router: router,
            _name: name,
        }
    }

    fn take(mut self) -> Option<InflightGuard> {
        self.guard.take()
    }
}

/// Serve HTTP/1.1 connections on `listener` until `shutdown` becomes `true`.
pub async fn serve_listener(
    listener: TcpListener,
    state: Arc<ProxyState>,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let mut conns = tokio::task::JoinSet::new();

    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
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
                            _ = shutdown.changed() => {
                                if *shutdown.borrow() {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }

        // Reap finished connection tasks opportunistically.
        while conns.try_join_next().is_some() {}
    }

    // Drain active connections briefly on shutdown.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !conns.is_empty() {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            conns.abort_all();
            break;
        }
        let _ = tokio::time::timeout(deadline - now, conns.join_next()).await;
    }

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
        assert_eq!(feed_json["recent"][1]["prompt_tail"], "timeout-test");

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
        let (cancel_rx, _monitor_guard) = spawn_client_gone_monitor(Some(&server_arc));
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
                    Mode::RaceThenClientGone => c >= 2,
                    Mode::StillReservedAfterInitialWait => true,
                }
            }
        }

        let sa = StubBackend::start("A", None).await;
        let sb = StubBackend::start("B", None).await;

        for mode in [
            Mode::RaceThenClear,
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
                Mode::RaceThenClear => {
                    assert_eq!(st, 200);
                    assert_eq!(cluster.waits.load(Ordering::SeqCst), 2, "must re-wait once on race window");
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
}
