//! Direct TB5 RDMA + Relay peer KV-cache transfer and single-flight dedup (owned by V2-U6).

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use http::{HeaderMap, Request};
use http_body::Frame;
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde_json::{json, Map, Value};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};

use crate::types::{
    BackendSpec, CacheTransport, InternalApi, PeerFetchConfig, PeerFetchResult, RdmaLinkConfig,
    RdmaOffer, RdmaPullResult, TransportMode,
};

/// TCP connect timeout per peer-fetch leg (matches `ds41-router.py` `CONNECT_S`).
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Fresh `/props` probe timeout cap.
pub const BUILD_PROBE_TIMEOUT: Duration = Duration::from_millis(500);

/// 2 MB buffered relay chunk size (docs/plan-v2.md §2).
pub const RELAY_BUF_BYTES: usize = 2 * 1024 * 1024;

/// Maximum wait cap base for single-flight followers (`FETCH_WAIT_MAX_S`).
pub const FETCH_WAIT_MAX_S: f64 = 300.0;

/// Grace added on top of `fetch_timeout` for single-flight followers (`FETCH_WAIT_GRACE_S`).
pub const FETCH_WAIT_GRACE_S: f64 = 10.0;

/// Independent timeout for Step 3 RDMA offer unpin (`DELETE /v1/cache/rdma/offer/{id}`).
pub const UNPIN_TIMEOUT: Duration = Duration::from_secs(3);

const MEMORY_REFUSAL_REASONS: &[&str] = &["memory_refused", "no_memory", "import_no_room"];

/// Follower wait cap (`max(FETCH_WAIT_MAX_S, fetch_timeout + FETCH_WAIT_GRACE_S)`).
pub fn fetch_wait_cap(fetch_timeout_s: f64) -> Duration {
    let base = if fetch_timeout_s.is_finite() {
        fetch_timeout_s.max(0.0) + FETCH_WAIT_GRACE_S
    } else {
        crate::util::MAX_SAFE_DURATION_SECS
    };
    crate::util::safe_duration_secs(
        FETCH_WAIT_MAX_S.max(base),
        FETCH_WAIT_MAX_S,
        crate::util::MAX_SAFE_DURATION_SECS,
    )
}

/// Returns `true` if `value` is a strictly positive ASCII decimal integer string.
pub fn positive_decimal_header(value: Option<&str>) -> Option<String> {
    let s = value?;
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let parsed: u128 = s.parse().ok()?;
    if parsed > 0 {
        Some(s.to_string())
    } else {
        None
    }
}

/// Capabilities and version parsed from `GET /props`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropsCapabilities {
    pub server_version: String,
    pub enabled: bool,
    pub http: bool,
    pub rdma: bool,
}

fn extract_props_version(val: &Value, reject_unknown: bool) -> Option<String> {
    let usable = |v: &Value| {
        v.as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty() && (!reject_unknown || *s != "unknown"))
            .map(ToString::to_string)
    };
    val.get("server_version")
        .and_then(usable)
        .or_else(|| {
            val.get("settings")
                .and_then(|s| s.get("version"))
                .and_then(usable)
        })
}

/// Parses `GET /props` JSON for `server_version` (or `settings.version`) and `cache_transfer.{enabled, http, rdma}`.
pub fn parse_props_report(val: &Value) -> Option<PropsCapabilities> {
    let obj = val.as_object()?;
    let server_version = extract_props_version(val, true)?;

    let ct = obj.get("cache_transfer")?.as_object()?;
    let enabled = ct.get("enabled")?.as_bool()?;
    let http = ct.get("http").and_then(|v| v.as_bool()).unwrap_or(enabled);
    let rdma = ct.get("rdma").and_then(|v| v.as_bool()).unwrap_or(false);

    Some(PropsCapabilities {
        server_version,
        enabled,
        http,
        rdma,
    })
}

fn raw_version_label(val: Option<&Value>) -> String {
    val.and_then(|v| extract_props_version(v, false))
        .unwrap_or_else(|| "unknown".to_string())
}

fn text_is_memory_refusal(text: &str) -> bool {
    text.contains("does not fit in GPU memory")
        || (text.contains("requires ~") && text.contains("GPU memory but only"))
}

fn extract_error_reason_and_message(raw: &[u8]) -> (Option<String>, String) {
    if raw.is_empty() {
        return (None, String::new());
    }
    if let Ok(val) = serde_json::from_slice::<Value>(raw) {
        if let Some(obj) = val.as_object() {
            if let Some(err) = obj.get("error") {
                if let Some(s) = err.as_str() {
                    return (None, s.to_string());
                }
                if let Some(eobj) = err.as_object() {
                    let reason = eobj
                        .get("reason")
                        .and_then(|v| {
                            if v.is_null() {
                                None
                            } else if let Some(s) = v.as_str() {
                                Some(s.to_string())
                            } else {
                                Some(v.to_string())
                            }
                        })
                        .filter(|s| !s.is_empty());
                    let detail = eobj
                        .get("message")
                        .and_then(|v| {
                            if v.is_null() {
                                None
                            } else if let Some(s) = v.as_str() {
                                Some(s.to_string())
                            } else {
                                Some(v.to_string())
                            }
                        })
                        .filter(|s| !s.is_empty());
                    let combined = match (&reason, &detail) {
                        (Some(r), Some(d)) => format!("{r}: {d}"),
                        (Some(r), None) => r.clone(),
                        (None, Some(d)) => d.clone(),
                        (None, None) => String::new(),
                    };
                    return (reason, combined);
                }
            }
            if let Some(reason) = obj.get("reason").and_then(|v| v.as_str()) {
                return (Some(reason.to_string()), reason.to_string());
            }
        }
    }
    let text = String::from_utf8_lossy(raw).trim().to_string();
    (None, text)
}

fn is_memory_refusal_response(status: u16, reason: Option<&str>, message: &str, raw: &[u8]) -> bool {
    if status == 507 {
        return true;
    }
    if let Some(r) = reason {
        if MEMORY_REFUSAL_REASONS.contains(&r) {
            return true;
        }
    }
    let first_tok = message.split(':').next().unwrap_or("").trim();
    if MEMORY_REFUSAL_REASONS.contains(&first_tok) {
        return true;
    }
    if text_is_memory_refusal(message) {
        return true;
    }
    let raw_str = String::from_utf8_lossy(raw);
    raw_str.contains("\"reason\":\"memory_refused\"")
        || raw_str.contains("\"reason\":\"import_no_room\"")
        || text_is_memory_refusal(&raw_str)
}

fn is_duplicate_409(status: u16, reason: Option<&str>, message: &str) -> bool {
    if status != 409 {
        return false;
    }
    if let Some(r) = reason {
        if matches!(r, "duplicate" | "stale_or_duplicate" | "stale_duplicate") {
            return true;
        }
    }
    let lower = message.to_ascii_lowercase();
    lower.contains("stale or duplicate") || lower.contains("duplicate")
}

#[derive(Debug, Clone)]
enum PropsCheckError {
    Connect {
        src_reason: Option<String>,
        dst_reason: Option<String>,
    },
    UnsupportedScheme(String),
    Timeout,
    Unsupported,
    AuthError { msg: String },
    MixedBuild { msg: String },
}

struct PropsGateOk {
    server_version: String,
    src_enabled: bool,
    src_http: bool,
    src_rdma: bool,
    dst_enabled: bool,
    dst_http: bool,
    dst_rdma: bool,
}

fn connect_error_reason(err: Option<&str>) -> Option<String> {
    err.filter(|e| e.starts_with("connect: "))
        .map(str::to_string)
}

fn extract_props_auth_header(
    auth_headers: &HeaderMap,
    configured_backend_key: Option<&str>,
    fallback_api_key: Option<&str>,
) -> Option<(&'static str, String)> {
    if let Some(k) = configured_backend_key
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(("Authorization", format!("Bearer {k}")));
    }
    for (hdr_name, canonical) in [
        ("authorization", "Authorization"),
        ("x-api-key", "X-Api-Key"),
    ] {
        let val = auth_headers
            .get(hdr_name)
            .and_then(|h| h.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(v) = val {
            return Some((canonical, v.to_string()));
        }
    }
    if let Some(k) = fallback_api_key
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(("Authorization", format!("Bearer {k}")));
    }
    None
}

async fn probe_props(
    backend: &BackendSpec,
    auth_header: Option<(&'static str, &str)>,
    timeout: Duration,
) -> (u16, Option<Value>, Option<String>) {
    match send_json_http_raw(backend, "GET", "/props", None, auth_header, timeout).await {
        Ok((status, bytes)) => {
            let val = serde_json::from_slice::<Value>(&bytes).ok();
            (status, val, None)
        }
        Err(HttpCallErr::UnsupportedScheme(e)) => {
            (0, None, Some(format!("unsupported scheme: {e}")))
        }
        Err(HttpCallErr::Connect(e)) => (0, None, Some(format!("connect: {e}"))),
        Err(HttpCallErr::Timeout) => (0, None, Some("timeout".to_string())),
        Err(HttpCallErr::Io(e)) => (0, None, Some(e)),
    }
}

async fn check_fresh_props(
    src: &BackendSpec,
    dst: &BackendSpec,
    auth_headers: &HeaderMap,
    backend_api_key: Option<&str>,
    fallback_api_key: Option<&str>,
    deadline: tokio::time::Instant,
    expected: Option<&str>,
) -> Result<PropsGateOk, PropsCheckError> {
    if src.scheme != "http" {
        return Err(PropsCheckError::UnsupportedScheme(format!(
            "unsupported scheme: {}",
            src.scheme
        )));
    }
    if dst.scheme != "http" {
        return Err(PropsCheckError::UnsupportedScheme(format!(
            "unsupported scheme: {}",
            dst.scheme
        )));
    }
    let now = tokio::time::Instant::now();
    if now >= deadline {
        return Err(PropsCheckError::Timeout);
    }
    let remaining = deadline.saturating_duration_since(now);
    let probe_timeout = BUILD_PROBE_TIMEOUT.min(remaining);
    let auth_owned = extract_props_auth_header(auth_headers, backend_api_key, fallback_api_key);
    let auth_ref = auth_owned.as_ref().map(|(k, v)| (*k, v.as_str()));

    let (src_res, dst_res) = tokio::join!(
        probe_props(src, auth_ref, probe_timeout),
        probe_props(dst, auth_ref, probe_timeout),
    );

    let (src_status, src_val, src_err) = src_res;
    let (dst_status, dst_val, dst_err) = dst_res;

    let src_conn = connect_error_reason(src_err.as_deref());
    let dst_conn = connect_error_reason(dst_err.as_deref());
    if src_conn.is_some() || dst_conn.is_some() {
        return Err(PropsCheckError::Connect {
            src_reason: src_conn,
            dst_reason: dst_conn,
        });
    }
    let after = tokio::time::Instant::now();
    if (src_err.as_deref() == Some("timeout") || dst_err.as_deref() == Some("timeout"))
        && (after >= deadline || probe_timeout < BUILD_PROBE_TIMEOUT)
    {
        return Err(PropsCheckError::Timeout);
    }

    if matches!(src_status, 404 | 501) || matches!(dst_status, 404 | 501) {
        return Err(PropsCheckError::Unsupported);
    }
    if matches!(src_status, 401 | 403) || matches!(dst_status, 401 | 403) {
        return Err(PropsCheckError::AuthError {
            msg: format!(
                "/props auth rejected ({}: {}, {}: {})",
                src.name, src_status, dst.name, dst_status
            ),
        });
    }

    let src_parsed = (src_status == 200)
        .then(|| src_val.as_ref().and_then(parse_props_report))
        .flatten();
    let dst_parsed = (dst_status == 200)
        .then(|| dst_val.as_ref().and_then(parse_props_report))
        .flatten();

    let src_label = src_parsed
        .as_ref()
        .map(|c| c.server_version.clone())
        .unwrap_or_else(|| raw_version_label(src_val.as_ref()));
    let dst_label = dst_parsed
        .as_ref()
        .map(|c| c.server_version.clone())
        .unwrap_or_else(|| raw_version_label(dst_val.as_ref()));
    let msg = format!(
        "mixed build: {} {}, {} {}",
        src.name, src_label, dst.name, dst_label
    );

    let (Some(src_caps), Some(dst_caps)) = (src_parsed, dst_parsed) else {
        return Err(PropsCheckError::MixedBuild {
            msg: format!("{msg} (failed or invalid /props poll)"),
        });
    };

    if src_caps.server_version != dst_caps.server_version {
        return Err(PropsCheckError::MixedBuild { msg });
    }
    if let Some(exp) = expected {
        if src_caps.server_version != exp {
            return Err(PropsCheckError::MixedBuild {
                msg: format!("{msg} (both were {exp} at export)"),
            });
        }
    }

    Ok(PropsGateOk {
        server_version: src_caps.server_version,
        src_enabled: src_caps.enabled,
        src_http: src_caps.http,
        src_rdma: src_caps.rdma,
        dst_enabled: dst_caps.enabled,
        dst_http: dst_caps.http,
        dst_rdma: dst_caps.rdma,
    })
}

tokio::task_local! {
    static INFLIGHT_HOLD: Arc<dyn std::any::Any + Send + Sync>;
}

/// Async-safe RDMA offer pin guard (Carbon finding #1).
///
/// Once `POST /v1/cache/rdma/offer` returns a `transfer_id`, this guard guarantees that
/// either `unpin_clean().await` / `unpin_unclean().await` sends `DELETE ?clean=1|0` inline,
/// or `Drop` spawns a detached task with an independent 3 s timeout sending `DELETE ?clean=0`
/// if the future is cancelled or exits uncleanly. An optional `inflight_hold` token keeps
/// `Backend.inflight > 0` across both inline and detached unpin calls.
struct OfferPinGuard {
    src: BackendSpec,
    transfer_id: String,
    bearer_key: Option<String>,
    disarmed: bool,
    inflight_hold: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

impl OfferPinGuard {
    fn new(
        src: BackendSpec,
        transfer_id: String,
        bearer_key: Option<String>,
        inflight_hold: Option<Arc<dyn std::any::Any + Send + Sync>>,
    ) -> Self {
        Self {
            src,
            transfer_id,
            bearer_key,
            disarmed: false,
            inflight_hold,
        }
    }

    async fn unpin(&mut self, clean: bool) {
        if self.disarmed {
            return;
        }
        let _ = send_rdma_unpin(
            &self.src,
            &self.transfer_id,
            self.bearer_key.as_deref(),
            clean,
        )
        .await;
        // Mark disarmed ONLY after the DELETE attempt completes, so cancellation
        // mid-unpin still triggers the detached ?clean=0 Drop fallback with inflight_hold.
        self.disarmed = true;
    }

    async fn unpin_clean(&mut self) {
        self.unpin(true).await;
    }

    async fn unpin_unclean(&mut self) {
        self.unpin(false).await;
    }
}

impl Drop for OfferPinGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        self.disarmed = true;
        let src = self.src.clone();
        let transfer_id = self.transfer_id.clone();
        let bearer_key = self.bearer_key.clone();
        let inflight_hold = self.inflight_hold.take();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _hold = inflight_hold;
                let _ = send_rdma_unpin(&src, &transfer_id, bearer_key.as_deref(), false).await;
            });
        }
    }
}

fn is_pre_dma_pull_rejection(status: u16) -> bool {
    matches!(status, 400 | 404 | 409 | 422 | 501 | 503 | 507)
}

fn encode_path_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

async fn send_rdma_unpin(
    src: &BackendSpec,
    transfer_id: &str,
    bearer_key: Option<&str>,
    clean: bool,
) -> Result<(), ()> {
    let clean_flag = if clean { "1" } else { "0" };
    let path = format!(
        "/v1/cache/rdma/offer/{}?clean={clean_flag}",
        encode_path_segment(transfer_id)
    );
    let _ = post_json_http(src, "DELETE", &path, None, bearer_key, UNPIN_TIMEOUT).await;
    Ok(())
}

#[derive(Debug)]
enum HttpCallErr {
    UnsupportedScheme(String),
    Connect(String),
    Timeout,
    Io(String),
}

async fn post_json_http(
    backend: &BackendSpec,
    method: &str,
    path: &str,
    body: Option<&Value>,
    bearer_key: Option<&str>,
    timeout: Duration,
) -> Result<(u16, Vec<u8>), HttpCallErr> {
    let bearer_owned = bearer_key.map(|k| format!("Bearer {k}"));
    let auth_hdr = bearer_owned.as_deref().map(|v| ("Authorization", v));
    send_json_http_raw(backend, method, path, body, auth_hdr, timeout).await
}

async fn send_json_http_raw(
    backend: &BackendSpec,
    method: &str,
    path: &str,
    body: Option<&Value>,
    auth_header: Option<(&'static str, &str)>,
    timeout: Duration,
) -> Result<(u16, Vec<u8>), HttpCallErr> {
    if backend.scheme != "http" {
        return Err(HttpCallErr::UnsupportedScheme(backend.scheme.clone()));
    }
    let addr = backend.addr();
    let payload_bytes = match body {
        Some(v) => serde_json::to_vec(v).map_err(|e| HttpCallErr::Io(e.to_string()))?,
        None => Vec::new(),
    };

    let fut = async {
        let connect_dur = timeout.min(CONNECT_TIMEOUT);
        let stream = match tokio::time::timeout(connect_dur, TcpStream::connect(&addr)).await {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => return Err(HttpCallErr::Connect(e.to_string())),
            Err(_) => return Err(HttpCallErr::Connect("timed out".to_string())),
        };
        let (mut sender, conn) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| HttpCallErr::Io(e.to_string()))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header("Host", &addr)
            .header("Connection", "close");
        if body.is_some() {
            builder = builder
                .header("Content-Type", "application/json")
                .header("Content-Length", payload_bytes.len());
        }
        if let Some((hdr_name, hdr_val)) = auth_header {
            builder = builder.header(hdr_name, hdr_val);
        }
        let req = builder
            .body(Full::new(Bytes::from(payload_bytes)))
            .map_err(|e| HttpCallErr::Io(e.to_string()))?;
        let resp = sender
            .send_request(req)
            .await
            .map_err(|e| HttpCallErr::Io(e.to_string()))?;
        let status = resp.status().as_u16();
        let bytes = Limited::new(resp.into_body(), 4 * 1024 * 1024)
            .collect()
            .await
            .map_err(|e| HttpCallErr::Io(e.to_string()))?
            .to_bytes()
            .to_vec();
        Ok((status, bytes))
    };

    match tokio::time::timeout(timeout, fut).await {
        Ok(res) => res,
        Err(_) => Err(HttpCallErr::Timeout),
    }
}

#[allow(clippy::too_many_arguments)]
fn make_result(
    ok: bool,
    transport: &str,
    stage: Option<&str>,
    outcome: &str,
    message: String,
    bytes: u64,
    offer_ms: Option<f64>,
    transfer_ms: Option<f64>,
    attach_ms: Option<f64>,
    total_ms: f64,
    terminal: bool,
    memory_refused: bool,
    duplicate: bool,
) -> PeerFetchResult {
    PeerFetchResult {
        ok,
        transport: transport.to_string(),
        stage: stage.map(ToString::to_string),
        outcome: outcome.to_string(),
        message,
        bytes,
        offer_ms,
        transfer_ms,
        attach_ms,
        total_ms,
        terminal,
        memory_refused,
        duplicate,
    }
}

fn elapsed_ms(t0: Instant) -> f64 {
    (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0
}

/// Optional callback invoked when a peer-fetch leg encounters a TCP connect failure.
pub type BackendFailureHook = Arc<dyn Fn(&str, &str) + Send + Sync>;

/// Optional structured JSON event sink for `PeerFetchCoordinator`.
pub type PeerFetchLogFn = Arc<dyn Fn(Value) + Send + Sync>;

type QpLockMap = std::sync::Mutex<HashMap<(String, String), Arc<tokio::sync::Mutex<()>>>>;

/// Direct TB5 RDMA transport implementing `docs/plan-v2.md` §3.3.
pub struct RdmaTransport {
    rdma_links: Vec<RdmaLinkConfig>,
    _internal: Option<Arc<dyn InternalApi>>,
    api_key: Option<String>,
    fallback_api_key: Option<String>,
    cache_transfer_key: Option<String>,
    offer_grace_ms: u64,
    on_backend_failed: Option<BackendFailureHook>,
    qp_locks: QpLockMap,
}

impl RdmaTransport {
    pub fn new(
        rdma_links: Vec<RdmaLinkConfig>,
        internal: Option<Arc<dyn InternalApi>>,
        offer_grace_ms: u64,
    ) -> Self {
        Self {
            rdma_links,
            _internal: internal,
            api_key: None,
            fallback_api_key: None,
            cache_transfer_key: None,
            offer_grace_ms,
            on_backend_failed: None,
            qp_locks: std::sync::Mutex::new(HashMap::new()),
        }
    }

    pub fn with_backend_api_key(mut self, key: Option<String>) -> Self {
        self.api_key = key;
        self
    }

    pub fn with_fallback_api_key(mut self, key: Option<String>) -> Self {
        self.fallback_api_key = key;
        self
    }

    pub fn with_api_key(self, key: Option<String>) -> Self {
        self.with_backend_api_key(key)
    }

    pub fn with_cache_transfer_key(mut self, key: Option<String>) -> Self {
        self.cache_transfer_key = key;
        self
    }

    pub fn with_failure_hook(mut self, hook: BackendFailureHook) -> Self {
        self.on_backend_failed = Some(hook);
        self
    }

    fn transfer_bearer_key(&self) -> Option<String> {
        self.cache_transfer_key.clone()
    }

    fn qp_lock(&self, src_box: &str, dst_box: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.qp_locks.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry((src_box.to_string(), dst_box.to_string()))
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    fn mark_failed(&self, backend_name: &str, reason: &str) {
        if let Some(ref cb) = self.on_backend_failed {
            cb(backend_name, reason);
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handshake_qp_pair(
        &self,
        src: &BackendSpec,
        dst: &BackendSpec,
        src_dev: &str,
        dst_dev: &str,
        offer: &RdmaOffer,
        bearer_key: Option<&str>,
        deadline: tokio::time::Instant,
        t0: Instant,
        offer_ms: f64,
    ) -> Result<(), Box<PeerFetchResult>> {
        let (Some(offer_gid), Some(offer_qpn)) = (
            offer.gid.as_deref().filter(|g| !g.is_empty()),
            offer.qpn,
        ) else {
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_bad_json",
                "missing src gid/qpn in offer".to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            )));
        };

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_timeout",
                "fetch deadline exceeded".to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            )));
        }
        let rem = deadline.saturating_duration_since(now);
        // Always pass reset=true on dst:/accept: offer_gid/offer_qpn are validated non-null above,
        // so dst always creates a fresh .recv QP (avoiding stale-PSN reuse on QPN collision and
        // bidirectional .send/.recv role ambiguity).
        let dst_body = json!({
            "peer_id": src.box_name,
            "rdma_dev": dst_dev,
            "peer_gid": offer_gid,
            "peer_qpn": offer_qpn,
            "peer_psn": offer.psn,
            "reset": true,
        });
        let (dst_status, dst_bytes) = post_json_http(
            dst,
            "POST",
            "/v1/cache/rdma/accept",
            Some(&dst_body),
            bearer_key,
            rem,
        )
        .await
        .map_err(|e| Box::new(self.accept_http_err(&dst.name, e, t0, offer_ms)))?;

        if dst_status != 200 {
            let (reason, msg) = extract_error_reason_and_message(&dst_bytes);
            if matches!(
                reason.as_deref(),
                Some("rdma_tp4_active" | "rdma_distributed_active")
            ) {
                return Err(Box::new(make_result(
                    false,
                    "rdma",
                    Some("accept"),
                    reason.as_deref().unwrap_or("rdma_tp4_active"),
                    msg,
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                )));
            }
            let fallback = matches!(dst_status, 404 | 501 | 503);
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                &format!("accept_{dst_status}"),
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                !fallback,
                false,
                false,
            )));
        }
        let dst_val: Value = serde_json::from_slice(&dst_bytes).map_err(|e| {
            Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_bad_json",
                e.to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            ))
        })?;
        let dst_ready = dst_val.get("status").and_then(Value::as_str) == Some("ready");
        if !dst_ready {
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_bad_json",
                format!("dst:/accept returned non-ready status {:?}", dst_val.get("status")),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            )));
        }
        let (Some(dst_gid), Some(dst_qpn)) = (
            dst_val.get("gid").and_then(Value::as_str).filter(|g| !g.is_empty()),
            dst_val.get("qpn").and_then(Value::as_u64).and_then(|v| u32::try_from(v).ok()),
        ) else {
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_bad_json",
                "missing or invalid dst gid/qpn".to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            )));
        };
        let dst_psn: u32 = match dst_val.get("psn") {
            None | Some(Value::Null) => 7,
            Some(v) => match v.as_u64().and_then(|n| u32::try_from(n).ok()) {
                Some(p) => p,
                None => {
                    return Err(Box::new(make_result(
                        false,
                        "rdma",
                        Some("accept"),
                        "accept_bad_json",
                        "invalid dst psn".to_string(),
                        0,
                        Some(offer_ms),
                        None,
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    )));
                }
            },
        };

        let now2 = tokio::time::Instant::now();
        if now2 >= deadline {
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_timeout",
                "fetch deadline exceeded".to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            )));
        }
        let rem2 = deadline.saturating_duration_since(now2);
        let src_body = json!({
            "transfer_id": offer.transfer_id,
            "peer_id": dst.box_name,
            "rdma_dev": src_dev,
            "peer_gid": dst_gid,
            "peer_qpn": dst_qpn,
            "peer_psn": dst_psn,
        });
        let (src_status, src_bytes) = post_json_http(
            src,
            "POST",
            "/v1/cache/rdma/accept",
            Some(&src_body),
            bearer_key,
            rem2,
        )
        .await
        .map_err(|e| Box::new(self.accept_http_err(&src.name, e, t0, offer_ms)))?;

        if src_status != 200 {
            let (reason, msg) = extract_error_reason_and_message(&src_bytes);
            if matches!(
                reason.as_deref(),
                Some("rdma_tp4_active" | "rdma_distributed_active")
            ) {
                return Err(Box::new(make_result(
                    false,
                    "rdma",
                    Some("accept"),
                    reason.as_deref().unwrap_or("rdma_tp4_active"),
                    msg,
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                )));
            }
            let fallback = matches!(src_status, 404 | 501 | 503)
                || (src_status == 409 && reason.as_deref() == Some("qp_reset"));
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                &format!("accept_{src_status}"),
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                !fallback,
                false,
                false,
            )));
        }
        // Verify src transitioned the exact offered sender QP to ready (never silently proceed if
        // src quiesced/restarted and created a mismatched QP).
        let src_val: Value = serde_json::from_slice(&src_bytes).map_err(|e| {
            Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_bad_json",
                e.to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            ))
        })?;
        let src_ready = src_val.get("status").and_then(Value::as_str) == Some("ready");
        let src_qpn_matches = src_val.get("qpn").and_then(Value::as_u64) == Some(u64::from(offer_qpn));
        let src_psn_matches = match offer.psn {
            None => true,
            Some(expected_psn) => src_val
                .get("psn")
                .and_then(Value::as_u64)
                .map(|p| (p as u32 & 0x00ff_ffff) == (expected_psn & 0x00ff_ffff))
                .unwrap_or(false),
        };
        if !src_ready || !src_qpn_matches || !src_psn_matches {
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_qp_mismatch",
                format!(
                    "src:/accept returned status={:?} qpn={:?} psn={:?}, expected ready qpn={offer_qpn} psn={:?}",
                    src_val.get("status"),
                    src_val.get("qpn"),
                    src_val.get("psn"),
                    offer.psn
                ),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                false,
                false,
                false,
            )));
        }
        Ok(())
    }

    /// Caller must hold `self.qp_lock(&src.box_name, &dst.box_name)` across this call and any
    /// cleanup `unpin_clean()` on failure so a queued waiter on the same link does not hit `rdma_busy`.
    #[allow(clippy::too_many_arguments)]
    async fn reset_and_handshake_qp(
        &self,
        src: &BackendSpec,
        dst: &BackendSpec,
        src_dev: &str,
        dst_dev: &str,
        offer: &mut RdmaOffer,
        bearer_key: Option<&str>,
        deadline: tokio::time::Instant,
        t0: Instant,
        offer_ms: f64,
    ) -> Result<(), Box<PeerFetchResult>> {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_timeout",
                "fetch deadline exceeded".to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            )));
        }
        let rem = deadline.saturating_duration_since(now);
        let reset_body = json!({
            "peer_id": dst.box_name,
            "rdma_dev": src_dev,
            "reset": true,
        });
        let (st, bytes) = post_json_http(
            src,
            "POST",
            "/v1/cache/rdma/accept",
            Some(&reset_body),
            bearer_key,
            rem,
        )
        .await
        .map_err(|e| Box::new(self.accept_http_err(&src.name, e, t0, offer_ms)))?;
        if st != 200 {
            let (reason, msg) = extract_error_reason_and_message(&bytes);
            if matches!(
                reason.as_deref(),
                Some("rdma_tp4_active" | "rdma_distributed_active")
            ) {
                return Err(Box::new(make_result(
                    false,
                    "rdma",
                    Some("accept"),
                    reason.as_deref().unwrap_or("rdma_tp4_active"),
                    msg,
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                )));
            }
            let fallback = matches!(st, 404 | 501 | 503);
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                &format!("accept_{st}"),
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                !fallback,
                false,
                false,
            )));
        }
        let val: Value = serde_json::from_slice(&bytes).map_err(|e| {
            Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_bad_json",
                e.to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            ))
        })?;
        let reset_init = val.get("status").and_then(Value::as_str) == Some("init");
        if !reset_init {
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_bad_json",
                format!("src:/accept(reset) returned non-init status {:?}", val.get("status")),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            )));
        }
        let (Some(new_gid), Some(new_qpn)) = (
            val.get("gid").and_then(Value::as_str).filter(|g| !g.is_empty()),
            val.get("qpn").and_then(Value::as_u64).and_then(|v| u32::try_from(v).ok()),
        ) else {
            return Err(Box::new(make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_bad_json",
                "missing or invalid reset gid/qpn".to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            )));
        };
        let new_psn: u32 = match val.get("psn") {
            None | Some(Value::Null) => 7,
            Some(v) => match v.as_u64().and_then(|n| u32::try_from(n).ok()) {
                Some(p) => p,
                None => {
                    return Err(Box::new(make_result(
                        false,
                        "rdma",
                        Some("accept"),
                        "accept_bad_json",
                        "invalid reset psn".to_string(),
                        0,
                        Some(offer_ms),
                        None,
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    )));
                }
            },
        };
        offer.gid = Some(new_gid.to_string());
        offer.qpn = Some(new_qpn);
        offer.psn = Some(new_psn);
        offer.qp_mode = Some("accept".to_string());

        self.handshake_qp_pair(
            src,
            dst,
            src_dev,
            dst_dev,
            offer,
            bearer_key,
            deadline,
            t0,
            offer_ms,
        )
        .await
    }

    fn accept_http_err(
        &self,
        backend_name: &str,
        err: HttpCallErr,
        t0: Instant,
        offer_ms: f64,
    ) -> PeerFetchResult {
        match err {
            HttpCallErr::Connect(e) => {
                self.mark_failed(backend_name, &format!("connect: {e}"));
                make_result(
                    false,
                    "rdma",
                    Some("accept"),
                    "accept_connect_error",
                    String::new(),
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                )
            }
            HttpCallErr::Timeout => make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_timeout",
                "accept deadline exceeded".to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            ),
            HttpCallErr::UnsupportedScheme(s) => make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_error",
                format!("unsupported scheme: {s}"),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            ),
            HttpCallErr::Io(e) => make_result(
                false,
                "rdma",
                Some("accept"),
                "accept_error",
                e,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            ),
        }
    }
}

#[async_trait]
impl CacheTransport for RdmaTransport {
    fn name(&self) -> &'static str {
        "rdma"
    }

    async fn transfer(
        &self,
        src: &BackendSpec,
        dst: &BackendSpec,
        session_key: &str,
        auth_headers: &HeaderMap,
        deadline: tokio::time::Instant,
    ) -> PeerFetchResult {
        let t0 = Instant::now();

        let Some((src_dev, _src_ip, dst_dev, _dst_ip)) = self
            .rdma_links
            .iter()
            .find_map(|l| l.match_pair(&src.box_name, &dst.box_name))
            .map(|(sd, si, dd, di)| {
                (
                    sd.to_string(),
                    si.to_string(),
                    dd.to_string(),
                    di.to_string(),
                )
            })
        else {
            return make_result(
                false,
                "rdma",
                Some("offer"),
                "rdma_no_link",
                format!("no rdma_links entry for {} -> {}", src.box_name, dst.box_name),
                0,
                None,
                None,
                None,
                elapsed_ms(t0),
                false,
                false,
                false,
            );
        };

        let bearer_key = self.transfer_bearer_key();

        // Fresh server_version + cache_transfer gate before Step 1 (Offer).
        let gate = match check_fresh_props(
            src,
            dst,
            auth_headers,
            self.api_key.as_deref(),
            self.fallback_api_key.as_deref(),
            deadline,
            None,
        )
        .await
        {
            Ok(g) => g,
            Err(PropsCheckError::UnsupportedScheme(msg)) => {
                return make_result(
                    false,
                    "rdma",
                    Some("offer"),
                    "offer_error",
                    msg,
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::Connect {
                src_reason,
                dst_reason,
            }) => {
                if let Some(ref reason) = src_reason {
                    self.mark_failed(&src.name, reason);
                }
                if let Some(ref reason) = dst_reason {
                    self.mark_failed(&dst.name, reason);
                }
                let (stage, outcome) = if src_reason.is_some() {
                    ("export", "export_connect_error")
                } else {
                    ("pull", "pull_connect_error")
                };
                return make_result(
                    false,
                    "rdma",
                    Some(stage),
                    outcome,
                    String::new(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::Timeout) => {
                return make_result(
                    false,
                    "rdma",
                    Some("export"),
                    "export_timeout",
                    "fetch deadline exceeded".to_string(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::Unsupported) => {
                return make_result(
                    false,
                    "rdma",
                    Some("offer"),
                    "rdma_unsupported",
                    "props endpoint unsupported".to_string(),
                    0,
                    None,
                    None,
                    None,
                    elapsed_ms(t0),
                    false,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::AuthError { msg }) => {
                return make_result(
                    false,
                    "rdma",
                    Some("export"),
                    "auth_error",
                    msg,
                    0,
                    None,
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::MixedBuild { msg }) => {
                return make_result(
                    false,
                    "rdma",
                    Some("export"),
                    "mixed_build",
                    msg,
                    0,
                    None,
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };

        if !gate.src_enabled || !gate.dst_enabled {
            return make_result(
                false,
                "rdma",
                Some("offer"),
                "cache_transfer_disabled",
                "cache_transfer.enabled=false on endpoint".to_string(),
                0,
                None,
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }

        if !gate.src_rdma || !gate.dst_rdma {
            return make_result(
                false,
                "rdma",
                Some("offer"),
                "rdma_unsupported",
                "cache_transfer.rdma=false on endpoint".to_string(),
                0,
                None,
                None,
                None,
                elapsed_ms(t0),
                false,
                false,
                false,
            );
        }

        // Step 1: POST src:/v1/cache/rdma/offer
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return make_result(
                false,
                "rdma",
                Some("offer"),
                "offer_timeout",
                "fetch deadline exceeded".to_string(),
                0,
                Some(elapsed_ms(t0)),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }
        // Serialize cold (offer + accept) per directed (src_box, dst_box) pair so two concurrent
        // cold transfers cannot interleave INIT QP handshakes. Released right after accept (or
        // immediately on warm persistent offers) before Step 2 pull.
        let link_lock = self.qp_lock(&src.box_name, &dst.box_name);
        let link_guard = match tokio::time::timeout_at(deadline, link_lock.lock()).await {
            Ok(g) => g,
            Err(_) => {
                return make_result(
                    false,
                    "rdma",
                    Some("offer"),
                    "offer_timeout",
                    "fetch deadline exceeded waiting for QP lock".to_string(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return make_result(
                false,
                "rdma",
                Some("offer"),
                "offer_timeout",
                "fetch deadline exceeded".to_string(),
                0,
                Some(elapsed_ms(t0)),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }
        let rem = deadline.saturating_duration_since(now);
        let pull_deadline_ms = (rem.as_millis() as u64).max(1);
        let expires_ms = pull_deadline_ms.saturating_add(self.offer_grace_ms);
        let offer_body = json!({
            "session_key": session_key,
            "peer_id": dst.box_name,
            "rdma_dev": src_dev,
            "expires_ms": expires_ms,
        });

        let offer_resp = post_json_http(
            src,
            "POST",
            "/v1/cache/rdma/offer",
            Some(&offer_body),
            bearer_key.as_deref(),
            rem,
        )
        .await;
        let offer_ms = elapsed_ms(t0);

        let (offer_status, offer_bytes) = match offer_resp {
            Ok(pair) => pair,
            Err(HttpCallErr::Connect(e)) => {
                self.mark_failed(&src.name, &format!("connect: {e}"));
                return make_result(
                    false,
                    "rdma",
                    Some("offer"),
                    "offer_connect_error",
                    String::new(),
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(HttpCallErr::Timeout) => {
                return make_result(
                    false,
                    "rdma",
                    Some("offer"),
                    "offer_timeout",
                    "offer deadline exceeded".to_string(),
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(HttpCallErr::UnsupportedScheme(s)) => {
                return make_result(
                    false,
                    "rdma",
                    Some("offer"),
                    "offer_error",
                    format!("unsupported scheme: {s}"),
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(HttpCallErr::Io(e)) => {
                return make_result(
                    false,
                    "rdma",
                    Some("offer"),
                    "offer_error",
                    e,
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };

        if offer_status == 204 {
            return make_result(
                false,
                "rdma",
                Some("offer"),
                "cache_miss",
                "session not cached on source".to_string(),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }

        if offer_status != 200 {
            let (reason, msg) = extract_error_reason_and_message(&offer_bytes);
            if offer_status == 404 {
                if reason.as_deref() == Some("cache_miss") {
                    return make_result(
                        false,
                        "rdma",
                        Some("offer"),
                        "cache_miss",
                        msg,
                        0,
                        Some(offer_ms),
                        None,
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    );
                }
                // Route-level 404 without cache_miss -> unmodified mlx-serve -> fallback-eligible!
                return make_result(
                    false,
                    "rdma",
                    Some("offer"),
                    "offer_404",
                    msg,
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    false,
                    false,
                    false,
                );
            }
            if matches!(
                reason.as_deref(),
                Some("rdma_tp4_active" | "rdma_distributed_active")
            ) {
                return make_result(
                    false,
                    "rdma",
                    Some("offer"),
                    reason.as_deref().unwrap_or("rdma_tp4_active"),
                    msg,
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            let fallback_eligible = matches!(offer_status, 501 | 503);
            return make_result(
                false,
                "rdma",
                Some("offer"),
                &format!("offer_{offer_status}"),
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                !fallback_eligible,
                false,
                false,
            );
        }

        let mut offer: RdmaOffer = match serde_json::from_slice(&offer_bytes) {
            Ok(o) => o,
            Err(e) => {
                return make_result(
                    false,
                    "rdma",
                    Some("offer"),
                    "offer_bad_json",
                    e.to_string(),
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };

        // Hold OfferPinGuard immediately once Step 1 succeeds, retaining any coordinator inflight token.
        let inflight_hold = INFLIGHT_HOLD.try_with(Arc::clone).ok();
        let mut pin_guard = OfferPinGuard::new(
            src.clone(),
            offer.transfer_id.clone(),
            bearer_key.clone(),
            inflight_hold,
        );

        if offer.server_version != gate.server_version {
            pin_guard.unpin_clean().await;
            return make_result(
                false,
                "rdma",
                Some("offer"),
                "mixed_build",
                format!(
                    "offer server_version {} != expected {}",
                    offer.server_version, gate.server_version
                ),
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }

        // Fresh server_version gate before Step 2 (Pull).
        if let Err(err) = check_fresh_props(
            src,
            dst,
            auth_headers,
            self.api_key.as_deref(),
            self.fallback_api_key.as_deref(),
            deadline,
            Some(&gate.server_version),
        )
        .await
        {
            pin_guard.unpin_clean().await;
            let (stage, outcome, msg) = match err {
                PropsCheckError::UnsupportedScheme(msg) => ("pull", "pull_error", msg),
                PropsCheckError::Connect {
                    src_reason,
                    dst_reason,
                } => {
                    if let Some(ref reason) = src_reason {
                        self.mark_failed(&src.name, reason);
                    }
                    if let Some(ref reason) = dst_reason {
                        self.mark_failed(&dst.name, reason);
                    }
                    if src_reason.is_some() {
                        ("export", "export_connect_error", String::new())
                    } else {
                        ("pull", "pull_connect_error", String::new())
                    }
                }
                PropsCheckError::Timeout => (
                    "import",
                    "import_timeout",
                    "fetch deadline exceeded".to_string(),
                ),
                PropsCheckError::AuthError { msg } => ("import", "auth_error", msg),
                PropsCheckError::MixedBuild { msg } => ("import", "mixed_build", msg),
                PropsCheckError::Unsupported => {
                    ("import", "mixed_build", "props endpoint unsupported".to_string())
                }
            };
            return make_result(
                false,
                "rdma",
                Some(stage),
                outcome,
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }

        // Step 1.5 (cold QP only): router-mediated UC QP INIT -> RTR -> RTS handshake via /v1/cache/rdma/accept.
        if offer.qp_mode.as_deref() == Some("accept") {
            if let Err(err_res) = self
                .handshake_qp_pair(
                    src,
                    dst,
                    &src_dev,
                    &dst_dev,
                    &offer,
                    bearer_key.as_deref(),
                    deadline,
                    t0,
                    offer_ms,
                )
                .await
            {
                // Unpin before releasing link_guard so a queued waiter on this (src, dst) pair
                // does not immediately collide with our pinned offer and hit 503 rdma_busy.
                pin_guard.unpin_clean().await;
                drop(link_guard);
                return *err_res;
            }
        }
        drop(link_guard);

        // Step 2: POST dst:/v1/cache/rdma/pull (with single self-heal retry on 409 qp_reset)
        let mut qp_reset_retried = false;
        let (pull_status, pull_bytes) = loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                // Deadline elapsed before sending dst:/pull: no DMA ran on this attempt, clean=1 is safe.
                pin_guard.unpin_clean().await;
                return make_result(
                    false,
                    "rdma",
                    Some("pull"),
                    "pull_timeout",
                    "fetch deadline exceeded".to_string(),
                    0,
                    Some(offer_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            let pull_rem = deadline.saturating_duration_since(now);
            let pull_rem_ms = (pull_rem.as_millis() as u64).max(1);
            let pull_body = json!({
                "transfer_id": offer.transfer_id,
                "session_key": session_key,
                "peer_id": src.box_name,
                "rdma_dev": dst_dev,
                "deadline_ms": pull_rem_ms,
                "offer": offer,
            });

            let pull_resp = post_json_http(
                dst,
                "POST",
                "/v1/cache/rdma/pull",
                Some(&pull_body),
                bearer_key.as_deref(),
                pull_rem,
            )
            .await;

            let (st, bytes) = match pull_resp {
                Ok(pair) => pair,
                Err(HttpCallErr::Timeout) => {
                    // Unclean timeout: await ?clean=0 inline while holding inflight.
                    pin_guard.unpin_unclean().await;
                    return make_result(
                        false,
                        "rdma",
                        Some("pull"),
                        "pull_timeout",
                        "pull deadline exceeded".to_string(),
                        0,
                        Some(offer_ms),
                        None,
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    );
                }
                Err(HttpCallErr::Connect(e)) => {
                    self.mark_failed(&dst.name, &format!("connect: {e}"));
                    pin_guard.unpin_unclean().await;
                    return make_result(
                        false,
                        "rdma",
                        Some("pull"),
                        "pull_error",
                        "pull connect error".to_string(),
                        0,
                        Some(offer_ms),
                        None,
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    );
                }
                Err(HttpCallErr::UnsupportedScheme(s)) => {
                    pin_guard.unpin_clean().await;
                    return make_result(
                        false,
                        "rdma",
                        Some("pull"),
                        "pull_error",
                        format!("unsupported scheme: {s}"),
                        0,
                        Some(offer_ms),
                        None,
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    );
                }
                Err(HttpCallErr::Io(_)) => {
                    // Unclean transport failure: await ?clean=0 inline while holding inflight.
                    pin_guard.unpin_unclean().await;
                    return make_result(
                        false,
                        "rdma",
                        Some("pull"),
                        "pull_error",
                        "pull transport error".to_string(),
                        0,
                        Some(offer_ms),
                        None,
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    );
                }
            };

            if st == 409 && !qp_reset_retried {
                let (r, _) = extract_error_reason_and_message(&bytes);
                if r.as_deref() == Some("qp_reset") {
                    qp_reset_retried = true;
                    let reset_lock = self.qp_lock(&src.box_name, &dst.box_name);
                    let reset_guard = match tokio::time::timeout_at(deadline, reset_lock.lock()).await {
                        Ok(g) => g,
                        Err(_) => {
                            pin_guard.unpin_clean().await;
                            return make_result(
                                false,
                                "rdma",
                                Some("accept"),
                                "accept_timeout",
                                "fetch deadline exceeded waiting for QP lock".to_string(),
                                0,
                                Some(offer_ms),
                                None,
                                None,
                                elapsed_ms(t0),
                                true,
                                false,
                                false,
                            );
                        }
                    };
                    if let Err(err_res) = self
                        .reset_and_handshake_qp(
                            src,
                            dst,
                            &src_dev,
                            &dst_dev,
                            &mut offer,
                            bearer_key.as_deref(),
                            deadline,
                            t0,
                            offer_ms,
                        )
                        .await
                    {
                        pin_guard.unpin_clean().await;
                        drop(reset_guard);
                        return *err_res;
                    }
                    drop(reset_guard);
                    continue;
                }
            }

            break (st, bytes);
        };

        if pull_status == 200 {
            let pull_res: RdmaPullResult = match serde_json::from_slice(&pull_bytes) {
                Ok(r) => r,
                Err(e) => {
                    // Malformed/truncated 200 JSON may mean DMA already ran on dst: quarantine on src!
                    pin_guard.unpin_unclean().await;
                    return make_result(
                        false,
                        "rdma",
                        Some("pull"),
                        "pull_bad_json",
                        e.to_string(),
                        0,
                        Some(offer_ms),
                        None,
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    );
                }
            };
            pin_guard.unpin_clean().await;
            return make_result(
                true,
                "rdma",
                None,
                "imported",
                String::new(),
                pull_res.bytes,
                Some(offer_ms),
                pull_res.rdma_ms,
                pull_res.attach_ms,
                elapsed_ms(t0),
                false,
                false,
                false,
            );
        }

        // Send clean=1 ONLY on known pre-DMA rejection status codes; send clean=0 on 500/502/504/other 5xx.
        if is_pre_dma_pull_rejection(pull_status) {
            pin_guard.unpin_clean().await;
        } else {
            pin_guard.unpin_unclean().await;
        }
        let (reason, msg) = extract_error_reason_and_message(&pull_bytes);

        if is_memory_refusal_response(pull_status, reason.as_deref(), &msg, &pull_bytes) {
            let outcome = if reason.as_deref() == Some("import_no_room") {
                "import_no_room".to_string()
            } else {
                format!("pull_{pull_status}")
            };
            return make_result(
                false,
                "rdma",
                Some("pull"),
                &outcome,
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                true,
                false,
            );
        }

        if pull_status == 409 && matches!(reason.as_deref(), Some("mixed_build" | "version_mismatch")) {
            return make_result(
                false,
                "rdma",
                Some("pull"),
                "mixed_build",
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }

        if is_duplicate_409(pull_status, reason.as_deref(), &msg) {
            return make_result(
                false,
                "rdma",
                Some("pull"),
                "pull_409",
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                true,
            );
        }

        if matches!(
            reason.as_deref(),
            Some("rdma_tp4_active" | "rdma_distributed_active")
        ) {
            return make_result(
                false,
                "rdma",
                Some("pull"),
                reason.as_deref().unwrap_or("rdma_tp4_active"),
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }

        if pull_status == 409 && reason.as_deref() == Some("qp_reset") {
            return make_result(
                false,
                "rdma",
                Some("pull"),
                "qp_reset",
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                false,
                false,
                false,
            );
        }

        if matches!(pull_status, 404 | 501 | 503) && reason.as_deref() != Some("cache_miss") {
            return make_result(
                false,
                "rdma",
                Some("pull"),
                &format!("pull_{pull_status}"),
                msg,
                0,
                Some(offer_ms),
                None,
                None,
                elapsed_ms(t0),
                false,
                false,
                false,
            );
        }

        make_result(
            false,
            "rdma",
            Some("pull"),
            &format!("pull_{pull_status}"),
            msg,
            0,
            Some(offer_ms),
            None,
            None,
            elapsed_ms(t0),
            true,
            false,
            false,
        )
    }
}

struct ChannelBody {
    rx: mpsc::Receiver<Result<Frame<Bytes>, std::io::Error>>,
}

impl http_body::Body for ChannelBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.rx.poll_recv(cx)
    }
}

/// Relay HTTP KV-cache transfer porting `ds41-router.py` `run_peer_fetch` with 2 MB buffers
/// and concurrent early-status detection via `tokio::select!`.
pub struct RelayTransport {
    _internal: Option<Arc<dyn InternalApi>>,
    api_key: Option<String>,
    fallback_api_key: Option<String>,
    cache_transfer_key: Option<String>,
    min_bytes_per_s: u64,
    on_backend_failed: Option<BackendFailureHook>,
}

impl RelayTransport {
    pub fn new(internal: Option<Arc<dyn InternalApi>>, min_bytes_per_s: u64) -> Self {
        Self {
            _internal: internal,
            api_key: None,
            fallback_api_key: None,
            cache_transfer_key: None,
            min_bytes_per_s,
            on_backend_failed: None,
        }
    }

    pub fn with_backend_api_key(mut self, key: Option<String>) -> Self {
        self.api_key = key;
        self
    }

    pub fn with_fallback_api_key(mut self, key: Option<String>) -> Self {
        self.fallback_api_key = key;
        self
    }

    pub fn with_api_key(self, key: Option<String>) -> Self {
        self.with_backend_api_key(key)
    }

    pub fn with_cache_transfer_key(mut self, key: Option<String>) -> Self {
        self.cache_transfer_key = key;
        self
    }

    pub fn with_failure_hook(mut self, hook: BackendFailureHook) -> Self {
        self.on_backend_failed = Some(hook);
        self
    }

    fn mark_failed(&self, backend_name: &str, reason: &str) {
        if let Some(ref cb) = self.on_backend_failed {
            cb(backend_name, reason);
        }
    }
}

async fn read_body_limited(
    body: hyper::body::Incoming,
    limit: usize,
    deadline: tokio::time::Instant,
) -> Result<Vec<u8>, &'static str> {
    let mut body = body;
    let mut out = Vec::new();
    while out.len() < limit {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err("timeout");
        }
        let rem = deadline.saturating_duration_since(now);
        match tokio::time::timeout(rem, body.frame()).await {
            Ok(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    let take = (limit - out.len()).min(data.len());
                    out.extend_from_slice(&data[..take]);
                }
            }
            Ok(Some(Err(_))) => return Err("io"),
            Ok(None) => break,
            Err(_) => return Err("timeout"),
        }
    }
    Ok(out)
}

fn import_error_result(
    status: u16,
    body_bytes: &[u8],
    relayed: u64,
    export_ms: f64,
    relay_ms: f64,
    import_ms: Option<f64>,
    t0: Instant,
) -> PeerFetchResult {
    let (reason, msg) = extract_error_reason_and_message(body_bytes);
    let mem = is_memory_refusal_response(status, reason.as_deref(), &msg, body_bytes);
    let dup = is_duplicate_409(status, reason.as_deref(), &msg);
    make_result(
        false,
        "relay",
        Some("import"),
        &format!("import_{status}"),
        msg,
        relayed,
        Some(export_ms),
        Some(relay_ms),
        import_ms,
        elapsed_ms(t0),
        true,
        mem,
        dup,
    )
}

#[async_trait]
impl CacheTransport for RelayTransport {
    fn name(&self) -> &'static str {
        "relay"
    }

    async fn transfer(
        &self,
        src: &BackendSpec,
        dst: &BackendSpec,
        session_key: &str,
        auth_headers: &HeaderMap,
        mut deadline: tokio::time::Instant,
    ) -> PeerFetchResult {
        let t0 = Instant::now();

        if src.scheme != "http" || dst.scheme != "http" {
            let bad = if src.scheme != "http" { &src.scheme } else { &dst.scheme };
            return make_result(
                false,
                "relay",
                Some("export"),
                "export_error",
                format!("unsupported scheme: {bad}"),
                0,
                Some(elapsed_ms(t0)),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }

        // 1. Fresh server_version + cache_transfer.http check before export.
        let gate = match check_fresh_props(
            src,
            dst,
            auth_headers,
            self.api_key.as_deref(),
            self.fallback_api_key.as_deref(),
            deadline,
            None,
        )
        .await
        {
            Ok(g) => g,
            Err(PropsCheckError::UnsupportedScheme(msg)) => {
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "export_error",
                    msg,
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::Connect {
                src_reason,
                dst_reason,
            }) => {
                if let Some(ref reason) = src_reason {
                    self.mark_failed(&src.name, reason);
                }
                if let Some(ref reason) = dst_reason {
                    self.mark_failed(&dst.name, reason);
                }
                let (stage, outcome) = if src_reason.is_some() {
                    ("export", "export_connect_error")
                } else {
                    ("import", "import_connect_error")
                };
                return make_result(
                    false,
                    "relay",
                    Some(stage),
                    outcome,
                    String::new(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::Timeout) => {
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "export_timeout",
                    "fetch deadline exceeded".to_string(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::AuthError { msg }) => {
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "auth_error",
                    msg,
                    0,
                    None,
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::MixedBuild { msg }) => {
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "mixed_build",
                    msg,
                    0,
                    None,
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::Unsupported) => {
                let msg = format!("mixed build: {} unknown, {} unknown", src.name, dst.name);
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "mixed_build",
                    msg,
                    0,
                    None,
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };

        if !gate.src_enabled || !gate.dst_enabled || !gate.src_http || !gate.dst_http {
            return make_result(
                false,
                "relay",
                Some("export"),
                "cache_transfer_disabled",
                "cache_transfer.http=false on endpoint".to_string(),
                0,
                None,
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }
        let expected_version = gate.server_version;

        // 2. Open export on src: POST /v1/cache/export.
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return make_result(
                false,
                "relay",
                Some("export"),
                "export_timeout",
                "fetch deadline exceeded".to_string(),
                0,
                Some(elapsed_ms(t0)),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }
        let src_addr = src.addr();
        let conn_timeout = CONNECT_TIMEOUT.min(deadline.saturating_duration_since(now));
        let src_stream = match tokio::time::timeout(conn_timeout, TcpStream::connect(&src_addr)).await
        {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                self.mark_failed(&src.name, &format!("connect: {e}"));
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "export_connect_error",
                    String::new(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(_) => {
                self.mark_failed(&src.name, "connect: timed out");
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "export_timeout",
                    "export connect timeout".to_string(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };

        let (mut src_sender, src_conn) = match http1::handshake(TokioIo::new(src_stream)).await {
            Ok(pair) => pair,
            Err(e) => {
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "export_error",
                    e.to_string(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };
        tokio::spawn(async move {
            let _ = src_conn.await;
        });

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return make_result(
                false,
                "relay",
                Some("export"),
                "export_timeout",
                "fetch deadline exceeded".to_string(),
                0,
                Some(elapsed_ms(t0)),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }
        let rem = deadline.saturating_duration_since(now);
        let export_deadline_ms = (rem.as_millis() as u64).max(1);
        let export_payload = json!({
            "session_key": session_key,
            "deadline_ms": export_deadline_ms,
        });
        let export_body = Bytes::from(serde_json::to_vec(&export_payload).unwrap_or_default());
        let mut req_builder = Request::builder()
            .method("POST")
            .uri("/v1/cache/export")
            .header("Host", &src_addr)
            .header("Content-Type", "application/json")
            .header("Content-Length", export_body.len())
            .header("Connection", "close");
        if let Some(ref key) = self.cache_transfer_key {
            req_builder = req_builder.header("Authorization", format!("Bearer {key}"));
        }
        let export_req = match req_builder.body(Full::new(export_body)) {
            Ok(r) => r,
            Err(e) => {
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "export_error",
                    e.to_string(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };

        let src_resp = match tokio::time::timeout(rem, src_sender.send_request(export_req)).await {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "export_error",
                    e.to_string(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(_) => {
                return make_result(
                    false,
                    "relay",
                    Some("export"),
                    "export_timeout",
                    "export response timeout".to_string(),
                    0,
                    Some(elapsed_ms(t0)),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };

        let export_ms = elapsed_ms(t0);
        let export_status = src_resp.status().as_u16();
        let import_peak = positive_decimal_header(
            src_resp
                .headers()
                .get("x-cache-import-peak")
                .and_then(|v| v.to_str().ok()),
        );
        let _cache_tokens = positive_decimal_header(
            src_resp
                .headers()
                .get("x-cache-tokens")
                .and_then(|v| v.to_str().ok()),
        );
        let content_len = src_resp
            .headers()
            .get(http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());

        if export_status != 200 {
            let body = read_body_limited(src_resp.into_body(), 65536, deadline)
                .await
                .unwrap_or_default();
            let (_, msg) = extract_error_reason_and_message(&body);
            return make_result(
                false,
                "relay",
                Some("export"),
                &format!("export_{export_status}"),
                msg,
                0,
                Some(export_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }

        let Some(export_len) = content_len.filter(|&n| n > 0) else {
            return make_result(
                false,
                "relay",
                Some("export"),
                "export_bad_length",
                "missing or zero Content-Length".to_string(),
                0,
                Some(export_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        };

        // Scale transfer deadline by payload size (clamped to prevent Instant overflow on malformed Content-Length).
        if self.min_bytes_per_s > 0 {
            let extra_s = (export_len as f64 / self.min_bytes_per_s as f64).min(86400.0);
            if extra_s.is_finite() && extra_s > 0.0 {
                if let Some(next_deadline) = deadline.checked_add(Duration::from_secs_f64(extra_s)) {
                    deadline = next_deadline;
                }
            }
        }

        // 3. Fresh server_version check before import.
        match check_fresh_props(
            src,
            dst,
            auth_headers,
            self.api_key.as_deref(),
            self.fallback_api_key.as_deref(),
            deadline,
            Some(expected_version.as_str()),
        )
        .await
        {
            Ok(_) => {}
            Err(PropsCheckError::UnsupportedScheme(msg)) => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "import_error",
                    msg,
                    0,
                    Some(export_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::Connect {
                src_reason,
                dst_reason,
            }) => {
                if let Some(ref reason) = src_reason {
                    self.mark_failed(&src.name, reason);
                }
                if let Some(ref reason) = dst_reason {
                    self.mark_failed(&dst.name, reason);
                }
                let (stage, outcome) = if src_reason.is_some() {
                    ("export", "export_connect_error")
                } else {
                    ("import", "import_connect_error")
                };
                return make_result(
                    false,
                    "relay",
                    Some(stage),
                    outcome,
                    String::new(),
                    0,
                    Some(export_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::Timeout) => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "import_timeout",
                    "fetch deadline exceeded".to_string(),
                    0,
                    Some(export_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::AuthError { msg }) => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "auth_error",
                    msg,
                    0,
                    Some(export_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::MixedBuild { msg }) => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "mixed_build",
                    msg,
                    0,
                    Some(export_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(PropsCheckError::Unsupported) => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "mixed_build",
                    "props poll failed before import".to_string(),
                    0,
                    Some(export_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        }

        // 4. Open import on dst: POST /v1/cache/import.
        let t_relay = Instant::now();
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return make_result(
                false,
                "relay",
                Some("import"),
                "import_timeout",
                "fetch deadline exceeded".to_string(),
                0,
                Some(export_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }
        let dst_addr = dst.addr();
        let dst_conn_timeout = CONNECT_TIMEOUT.min(deadline.saturating_duration_since(now));
        let dst_stream =
            match tokio::time::timeout(dst_conn_timeout, TcpStream::connect(&dst_addr)).await {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    self.mark_failed(&dst.name, &format!("connect: {e}"));
                    return make_result(
                        false,
                        "relay",
                        Some("import"),
                        "import_connect_error",
                        String::new(),
                        0,
                        Some(export_ms),
                        None,
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    );
                }
                Err(_) => {
                    self.mark_failed(&dst.name, "connect: timed out");
                    return make_result(
                        false,
                        "relay",
                        Some("import"),
                        "import_timeout",
                        "import connect timeout".to_string(),
                        0,
                        Some(export_ms),
                        None,
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    );
                }
            };

        let (mut dst_sender, dst_conn) = match http1::handshake(TokioIo::new(dst_stream)).await {
            Ok(pair) => pair,
            Err(e) => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "import_error",
                    e.to_string(),
                    0,
                    Some(export_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };
        tokio::spawn(async move {
            let _ = dst_conn.await;
        });

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return make_result(
                false,
                "relay",
                Some("import"),
                "import_timeout",
                "fetch deadline exceeded".to_string(),
                0,
                Some(export_ms),
                None,
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }
        let import_deadline_ms = (deadline.saturating_duration_since(now).as_millis() as u64).max(1);
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);

        let mut imp_builder = Request::builder()
            .method("POST")
            .uri("/v1/cache/import")
            .header("Host", &dst_addr)
            .header("Content-Type", "application/octet-stream")
            .header("Content-Length", export_len.to_string())
            .header("X-Cache-Deadline-Ms", import_deadline_ms.to_string())
            .header("X-Session-Key", session_key)
            .header("Connection", "close");
        if let Some(ref peak) = import_peak {
            imp_builder = imp_builder.header("X-Cache-Import-Peak", peak);
        }
        if let Some(ref key) = self.cache_transfer_key {
            imp_builder = imp_builder.header("Authorization", format!("Bearer {key}"));
        }
        let imp_req = match imp_builder.body(ChannelBody { rx }) {
            Ok(r) => r,
            Err(e) => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "import_error",
                    e.to_string(),
                    0,
                    Some(export_ms),
                    None,
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };

        let resp_fut = dst_sender.send_request(imp_req);
        tokio::pin!(resp_fut);

        // 5. Stream src -> dst in 2 MB chunks while concurrently checking early dst response!
        let mut src_body = src_resp.into_body();
        let mut buf = BytesMut::with_capacity(RELAY_BUF_BYTES.min(export_len as usize));
        let mut relayed: u64 = 0;

        loop {
            let sleep = tokio::time::sleep_until(deadline);
            tokio::pin!(sleep);

            tokio::select! {
                biased;
                early = &mut resp_fut => {
                    let relay_ms = elapsed_ms(t_relay);
                    match early {
                        Ok(resp) => {
                            let status = resp.status().as_u16();
                            let body = read_body_limited(resp.into_body(), 65536, deadline)
                                .await
                                .unwrap_or_default();
                            if status == 200 && relayed >= export_len {
                                return make_result(
                                    true,
                                    "relay",
                                    None,
                                    "imported",
                                    String::new(),
                                    relayed,
                                    Some(export_ms),
                                    Some(relay_ms),
                                    Some(0.0),
                                    elapsed_ms(t0),
                                    false,
                                    false,
                                    false,
                                );
                            }
                            return import_error_result(status, &body, relayed, export_ms, relay_ms, None, t0);
                        }
                        Err(e) => {
                            return make_result(
                                false,
                                "relay",
                                Some("import"),
                                "import_error",
                                e.to_string(),
                                relayed,
                                Some(export_ms),
                                Some(relay_ms),
                                None,
                                elapsed_ms(t0),
                                true,
                                false,
                                false,
                            );
                        }
                    }
                }
                _ = &mut sleep => {
                    return make_result(
                        false,
                        "relay",
                        Some("relay"),
                        "relay_timeout",
                        "relay deadline exceeded".to_string(),
                        relayed,
                        Some(export_ms),
                        Some(elapsed_ms(t_relay)),
                        None,
                        elapsed_ms(t0),
                        true,
                        false,
                        false,
                    );
                }
                frame_opt = src_body.frame() => {
                    match frame_opt {
                        Some(Ok(frame)) => {
                            if let Some(data) = frame.data_ref() {
                                if !data.is_empty() {
                                    let mut slice = data.as_ref();
                                    while !slice.is_empty() {
                                        let space = RELAY_BUF_BYTES.saturating_sub(buf.len());
                                        let take = space.min(slice.len());
                                        buf.put_slice(&slice[..take]);
                                        slice = &slice[take..];

                                        if buf.len() >= RELAY_BUF_BYTES {
                                            let chunk = buf.split().freeze();
                                            let chunk_len = chunk.len() as u64;
                                            if let Some(err_res) = send_chunk_or_early(
                                                &tx,
                                                &mut resp_fut,
                                                chunk,
                                                deadline,
                                                relayed,
                                                export_ms,
                                                t_relay,
                                                t0,
                                            )
                                            .await
                                            {
                                                return err_res;
                                            }
                                            relayed += chunk_len;
                                        }
                                    }
                                }
                            }
                        }
                        Some(Err(e)) => {
                            let outcome = if is_short_body_error(&e) {
                                "relay_short"
                            } else {
                                "relay_error"
                            };
                            return make_result(
                                false,
                                "relay",
                                Some("relay"),
                                outcome,
                                e.to_string(),
                                relayed,
                                Some(export_ms),
                                Some(elapsed_ms(t_relay)),
                                None,
                                elapsed_ms(t0),
                                true,
                                false,
                                false,
                            );
                        }
                        None => {
                            // EOF on src. Flush remaining buffer if any.
                            if !buf.is_empty() {
                                let chunk = buf.split().freeze();
                                let chunk_len = chunk.len() as u64;
                                if let Some(err_res) = send_chunk_or_early(
                                    &tx,
                                    &mut resp_fut,
                                    chunk,
                                    deadline,
                                    relayed,
                                    export_ms,
                                    t_relay,
                                    t0,
                                )
                                .await
                                {
                                    return err_res;
                                }
                                relayed += chunk_len;
                            }
                            break;
                        }
                    }
                }
            }
        }

        let relay_ms = elapsed_ms(t_relay);
        if relayed < export_len {
            return make_result(
                false,
                "relay",
                Some("relay"),
                "relay_short",
                format!("short export body: relayed {relayed} < {export_len}"),
                relayed,
                Some(export_ms),
                Some(relay_ms),
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }

        // Close sender so dst knows body is complete, then await final import status.
        drop(tx);
        let t_import = Instant::now();
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return make_result(
                false,
                "relay",
                Some("import"),
                "import_timeout",
                "import deadline exceeded".to_string(),
                relayed,
                Some(export_ms),
                Some(relay_ms),
                Some(elapsed_ms(t_import)),
                elapsed_ms(t0),
                true,
                false,
                false,
            );
        }
        let rem = deadline.saturating_duration_since(now);
        let resp = match tokio::time::timeout(rem, &mut resp_fut).await {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "import_error",
                    e.to_string(),
                    relayed,
                    Some(export_ms),
                    Some(relay_ms),
                    Some(elapsed_ms(t_import)),
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(_) => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "import_timeout",
                    "import response timeout".to_string(),
                    relayed,
                    Some(export_ms),
                    Some(relay_ms),
                    Some(elapsed_ms(t_import)),
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };

        let status = resp.status().as_u16();
        let body = match read_body_limited(resp.into_body(), 65536, deadline).await {
            Ok(b) => b,
            Err("timeout") => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "import_timeout",
                    "import body timeout".to_string(),
                    relayed,
                    Some(export_ms),
                    Some(relay_ms),
                    Some(elapsed_ms(t_import)),
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
            Err(_) => {
                return make_result(
                    false,
                    "relay",
                    Some("import"),
                    "import_error",
                    "import body read error".to_string(),
                    relayed,
                    Some(export_ms),
                    Some(relay_ms),
                    Some(elapsed_ms(t_import)),
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                );
            }
        };
        let import_ms = elapsed_ms(t_import);

        if status != 200 {
            return import_error_result(
                status,
                &body,
                relayed,
                export_ms,
                relay_ms,
                Some(import_ms),
                t0,
            );
        }

        make_result(
            true,
            "relay",
            None,
            "imported",
            String::new(),
            relayed,
            Some(export_ms),
            Some(relay_ms),
            Some(import_ms),
            elapsed_ms(t0),
            false,
            false,
            false,
        )
    }
}

fn is_short_body_error(err: &hyper::Error) -> bool {
    if err.is_incomplete_message() {
        return true;
    }
    let mut cur: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(err);
    while let Some(src) = cur {
        if let Some(io_err) = src.downcast_ref::<std::io::Error>() {
            if io_err.kind() == std::io::ErrorKind::UnexpectedEof {
                return true;
            }
        }
        cur = src.source();
    }
    false
}

#[allow(clippy::too_many_arguments)]
async fn send_chunk_or_early<F>(
    tx: &mpsc::Sender<Result<Frame<Bytes>, std::io::Error>>,
    resp_fut: &mut Pin<&mut F>,
    chunk: Bytes,
    deadline: tokio::time::Instant,
    relayed: u64,
    export_ms: f64,
    t_relay: Instant,
    t0: Instant,
) -> Option<PeerFetchResult>
where
    F: std::future::Future<Output = Result<hyper::Response<hyper::body::Incoming>, hyper::Error>>,
{
    let send_fut = tx.send(Ok(Frame::data(chunk)));
    let sleep = tokio::time::sleep_until(deadline);
    tokio::pin!(send_fut, sleep);

    tokio::select! {
        biased;
        early = &mut *resp_fut => {
            let relay_ms = elapsed_ms(t_relay);
            match early {
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let body = read_body_limited(resp.into_body(), 65536, deadline)
                        .await
                        .unwrap_or_default();
                    Some(import_error_result(status, &body, relayed, export_ms, relay_ms, None, t0))
                }
                Err(e) => Some(make_result(
                    false,
                    "relay",
                    Some("import"),
                    "import_error",
                    e.to_string(),
                    relayed,
                    Some(export_ms),
                    Some(relay_ms),
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                )),
            }
        }
        _ = &mut sleep => {
            Some(make_result(
                false,
                "relay",
                Some("import"),
                "import_timeout",
                "import send deadline exceeded".to_string(),
                relayed,
                Some(export_ms),
                Some(elapsed_ms(t_relay)),
                None,
                elapsed_ms(t0),
                true,
                false,
                false,
            ))
        }
        send_res = &mut send_fut => {
            if send_res.is_err() {
                let relay_ms = elapsed_ms(t_relay);
                // Channel closed because dst connection terminated; check if early response arrived.
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now()).min(Duration::from_millis(500));
                if let Ok(Ok(resp)) = tokio::time::timeout(rem, &mut *resp_fut).await {
                    let status = resp.status().as_u16();
                    let body = read_body_limited(resp.into_body(), 65536, deadline)
                        .await
                        .unwrap_or_default();
                    return Some(import_error_result(status, &body, relayed, export_ms, relay_ms, None, t0));
                }
                return Some(make_result(
                    false,
                    "relay",
                    Some("import"),
                    "import_error",
                    "import stream closed".to_string(),
                    relayed,
                    Some(export_ms),
                    Some(relay_ms),
                    None,
                    elapsed_ms(t0),
                    true,
                    false,
                    false,
                ));
            }
            None
        }
    }
}

/// 2-tier transport ladder (`rdma` -> `relay` only on non-terminal RDMA unavailability in `Auto` mode).
pub struct AutoTransport {
    mode: TransportMode,
    rdma: RdmaTransport,
    relay: RelayTransport,
}

impl AutoTransport {
    pub fn new(mode: TransportMode, rdma: RdmaTransport, relay: RelayTransport) -> Self {
        Self { mode, rdma, relay }
    }

    pub fn from_config(
        cfg: &PeerFetchConfig,
        rdma_links: Vec<RdmaLinkConfig>,
        internal: Option<Arc<dyn InternalApi>>,
    ) -> Self {
        let rdma = RdmaTransport::new(rdma_links, internal.clone(), cfg.offer_grace_ms);
        let relay = RelayTransport::new(internal, cfg.min_bytes_per_s);
        Self::new(cfg.transport, rdma, relay)
    }

    pub async fn transfer_with_meta(
        &self,
        src: &BackendSpec,
        dst: &BackendSpec,
        session_key: &str,
        auth_headers: &HeaderMap,
        deadline: tokio::time::Instant,
    ) -> (PeerFetchResult, bool) {
        match self.mode {
            TransportMode::Relay => (
                self.relay
                    .transfer(src, dst, session_key, auth_headers, deadline)
                    .await,
                false,
            ),
            TransportMode::Rdma => (
                self.rdma
                    .transfer(src, dst, session_key, auth_headers, deadline)
                    .await,
                false,
            ),
            TransportMode::Auto => {
                let rdma_res = self
                    .rdma
                    .transfer(src, dst, session_key, auth_headers, deadline)
                    .await;
                if rdma_res.ok || rdma_res.terminal {
                    return (rdma_res, false);
                }
                let relay_res = self
                    .relay
                    .transfer(src, dst, session_key, auth_headers, deadline)
                    .await;
                (relay_res, true)
            }
        }
    }
}

#[async_trait]
impl CacheTransport for AutoTransport {
    fn name(&self) -> &'static str {
        match self.mode {
            TransportMode::Auto => "auto",
            TransportMode::Rdma => "rdma",
            TransportMode::Relay => "relay",
        }
    }

    async fn transfer(
        &self,
        src: &BackendSpec,
        dst: &BackendSpec,
        session_key: &str,
        auth_headers: &HeaderMap,
        deadline: tokio::time::Instant,
    ) -> PeerFetchResult {
        self.transfer_with_meta(src, dst, session_key, auth_headers, deadline)
            .await
            .0
    }
}

/// Optional hook for holding `Backend.inflight` across the entire transfer including Step 3 unpin.
pub trait InflightTracker: Send + Sync {
    fn acquire(&self, backend_name: &str);
    fn release(&self, backend_name: &str);
}

struct InflightGuard {
    tracker: Option<Arc<dyn InflightTracker>>,
    backends: Vec<String>,
}

impl InflightGuard {
    fn acquire(tracker: Option<&Arc<dyn InflightTracker>>, names: &[&str]) -> Self {
        let mut acquired = Vec::new();
        if let Some(t) = tracker {
            for &name in names {
                t.acquire(name);
                acquired.push(name.to_string());
            }
        }
        Self {
            tracker: tracker.cloned(),
            backends: acquired,
        }
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if let Some(ref t) = self.tracker {
            for name in &self.backends {
                t.release(name);
            }
        }
    }
}

/// Result for a follower or leader calling `PeerFetchCoordinator`.
#[derive(Debug, Clone)]
pub enum FetchOutcome {
    Leader(PeerFetchResult),
    WaitedImported(PeerFetchResult),
    WaitedFailed { stage: String, result: PeerFetchResult },
    WaitedTimeout,
}

impl FetchOutcome {
    pub fn is_imported(&self) -> bool {
        match self {
            FetchOutcome::Leader(r) | FetchOutcome::WaitedImported(r) => r.ok,
            _ => false,
        }
    }

    pub fn result(&self) -> Option<&PeerFetchResult> {
        match self {
            FetchOutcome::Leader(r)
            | FetchOutcome::WaitedImported(r)
            | FetchOutcome::WaitedFailed { result: r, .. } => Some(r),
            FetchOutcome::WaitedTimeout => None,
        }
    }
}

#[derive(Clone)]
struct LastTransferStats {
    src: String,
    dst: String,
    transport: String,
    bytes: u64,
    gb_per_s: Option<f64>,
    stage_ms: Value,
    outcome: String,
}

#[derive(Default)]
struct PeerFetchTelemetry {
    bytes_with_duration: u64,
    secs_total: f64,
    last: Option<LastTransferStats>,
}

fn compute_transfer_rates(bytes: u64, secs: f64) -> (Option<f64>, Option<f64>) {
    if bytes == 0 || secs <= 0.0 {
        return (None, None);
    }
    let bps = bytes as f64 / secs;
    let gbps = (bytes as f64 / (1024.0 * 1024.0 * 1024.0)) / secs;
    let bps_rounded = (bps * 100.0).round() / 100.0;
    let gbps_rounded = (gbps * 1_000_000.0).round() / 1_000_000.0;
    (
        Some(if bps_rounded > 0.0 { bps_rounded } else { bps }),
        Some(if gbps_rounded > 0.0 { gbps_rounded } else { gbps }),
    )
}

#[derive(Default)]
struct PeerFetchCounters {
    total: AtomicU64,
    imported: AtomicU64,
    rdma: AtomicU64,
    relay: AtomicU64,
    fallback: AtomicU64,
    failed: AtomicU64,
    bytes_total: AtomicU64,
    failed_by_stage: Mutex<HashMap<String, u64>>,
    telemetry: Mutex<PeerFetchTelemetry>,
}

struct InFlightEntry {
    dst_name: String,
    tx: watch::Sender<Option<PeerFetchResult>>,
}

struct LeaderFlightCleanup {
    key: String,
    in_flight: Arc<Mutex<HashMap<String, InFlightEntry>>>,
    tx: watch::Sender<Option<PeerFetchResult>>,
    finished: bool,
    _inflight_guard: Arc<InflightGuard>,
}

impl Drop for LeaderFlightCleanup {
    fn drop(&mut self) {
        {
            let mut guard = self.in_flight.lock().expect("in_flight mutex poisoned");
            if let Some(existing) = guard.get(&self.key) {
                if existing.tx.same_channel(&self.tx) {
                    guard.remove(&self.key);
                }
            }
        }
        if !self.finished {
            let _ = self.tx.send(Some(make_result(
                false,
                "cancelled",
                Some("export"),
                "cancelled",
                "leader fetch cancelled".to_string(),
                0,
                None,
                None,
                None,
                0.0,
                true,
                false,
                false,
            )));
        }
    }
}

/// Single-flight per-key coordinator using `tokio::sync::watch` and tracking `/stats.json["cluster"]["peer_fetch"]`.
pub struct PeerFetchCoordinator {
    transport: Arc<AutoTransport>,
    timeout_s: f64,
    in_flight: Arc<Mutex<HashMap<String, InFlightEntry>>>,
    inflight_tracker: Option<Arc<dyn InflightTracker>>,
    counters: PeerFetchCounters,
    log_fn: Option<PeerFetchLogFn>,
}

impl PeerFetchCoordinator {
    pub fn new(transport: Arc<AutoTransport>, timeout_s: f64) -> Self {
        Self {
            transport,
            timeout_s,
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            inflight_tracker: None,
            counters: PeerFetchCounters::default(),
            log_fn: None,
        }
    }

    pub fn with_inflight_tracker(mut self, tracker: Arc<dyn InflightTracker>) -> Self {
        self.inflight_tracker = Some(tracker);
        self
    }

    pub fn with_log_fn(mut self, log_fn: PeerFetchLogFn) -> Self {
        self.log_fn = Some(log_fn);
        self
    }

    /// Execute a single-flight transfer for `key` (`session_key` sent on wire) or join an active leader.
    ///
    /// When `hold_dst` is false (request-path), `src` inflight is acquired for the duration of the fetch;
    /// when `hold_dst` is true (`Mover`), both `src` and `dst` inflight are acquired.
    #[allow(clippy::too_many_arguments)]
    pub async fn fetch_or_wait(
        &self,
        key: &str,
        session_key: &str,
        src: &BackendSpec,
        dst: &BackendSpec,
        auth_headers: &HeaderMap,
        timeout_override: Option<Duration>,
        hold_dst: bool,
    ) -> FetchOutcome {
        enum FlightRole {
            Leader(watch::Sender<Option<PeerFetchResult>>),
            Follower {
                same_dst: bool,
                leader_dst: String,
                rx: watch::Receiver<Option<PeerFetchResult>>,
            },
        }

        let role = {
            let mut guard = self.in_flight.lock().expect("in_flight mutex poisoned");
            if let Some(entry) = guard.get(key) {
                FlightRole::Follower {
                    same_dst: entry.dst_name == dst.name,
                    leader_dst: entry.dst_name.clone(),
                    rx: entry.tx.subscribe(),
                }
            } else {
                let (tx, _rx) = watch::channel(None);
                guard.insert(
                    key.to_string(),
                    InFlightEntry {
                        dst_name: dst.name.clone(),
                        tx: tx.clone(),
                    },
                );
                FlightRole::Leader(tx)
            }
        };

        let tx = match role {
            FlightRole::Follower {
                same_dst,
                leader_dst,
                mut rx,
            } => {
                let cap = fetch_wait_cap(
                    timeout_override
                        .map(|d| d.as_secs_f64())
                        .unwrap_or(self.timeout_s),
                );
                let wait_res = tokio::time::timeout(cap, rx.wait_for(|v| v.is_some())).await;
                return match wait_res {
                    Ok(Ok(val_ref)) => {
                        let res = val_ref.as_ref().expect("wait_for guarantees Some").clone();
                        if !same_dst {
                            let mismatch = make_result(
                                false,
                                "coordinator",
                                Some("skipped"),
                                "skipped:different_dst",
                                format!(
                                    "in-flight transfer targeted {leader_dst}, not {}",
                                    dst.name
                                ),
                                0,
                                None,
                                None,
                                None,
                                res.total_ms,
                                true,
                                false,
                                false,
                            );
                            return FetchOutcome::WaitedFailed {
                                stage: "skipped".to_string(),
                                result: mismatch,
                            };
                        }
                        if res.ok {
                            FetchOutcome::WaitedImported(res)
                        } else {
                            let stage = res.stage.clone().unwrap_or_else(|| "export".to_string());
                            FetchOutcome::WaitedFailed { stage, result: res }
                        }
                    }
                    Ok(Err(_)) | Err(_) => FetchOutcome::WaitedTimeout,
                };
            }
            FlightRole::Leader(tx) => tx,
        };

        let inflight_guard = Arc::new(if hold_dst {
            InflightGuard::acquire(self.inflight_tracker.as_ref(), &[&src.name, &dst.name])
        } else {
            InflightGuard::acquire(self.inflight_tracker.as_ref(), &[&src.name])
        });

        let mut cleanup = LeaderFlightCleanup {
            key: key.to_string(),
            in_flight: Arc::clone(&self.in_flight),
            tx: tx.clone(),
            finished: false,
            _inflight_guard: Arc::clone(&inflight_guard),
        };

        self.counters.total.fetch_add(1, Ordering::Relaxed);
        let dur = timeout_override.unwrap_or_else(|| {
            crate::util::safe_duration_secs(
                self.timeout_s,
                0.01,
                crate::util::MAX_SAFE_DURATION_SECS,
            )
        });
        let deadline = crate::util::safe_tokio_deadline(dur);
        let wall_t0 = Instant::now();

        let hold: Arc<dyn std::any::Any + Send + Sync> = inflight_guard;
        let (res, fell_back) = INFLIGHT_HOLD
            .scope(
                hold,
                self.transport
                    .transfer_with_meta(src, dst, session_key, auth_headers, deadline),
            )
            .await;
        let wall_secs = wall_t0.elapsed().as_secs_f64();

        if fell_back {
            self.counters.fallback.fetch_add(1, Ordering::Relaxed);
        }
        if res.ok {
            self.counters.imported.fetch_add(1, Ordering::Relaxed);
            self.counters
                .bytes_total
                .fetch_add(res.bytes, Ordering::Relaxed);
            if res.transport == "rdma" {
                self.counters.rdma.fetch_add(1, Ordering::Relaxed);
            } else {
                self.counters.relay.fetch_add(1, Ordering::Relaxed);
            }
        } else {
            self.counters.failed.fetch_add(1, Ordering::Relaxed);
            let stage = res.stage.as_deref().unwrap_or("export");
            let mut stages = self
                .counters
                .failed_by_stage
                .lock()
                .expect("failed_by_stage mutex poisoned");
            *stages.entry(stage.to_string()).or_insert(0) += 1;
        }

        let transfer_secs = if res.total_ms > 0.0 {
            res.total_ms / 1000.0
        } else {
            wall_secs.max(1e-6)
        };
        let (_, last_gb_per_s) = compute_transfer_rates(res.bytes, transfer_secs);
        let stage_ms = json!({
            "offer": res.offer_ms,
            "transfer": res.transfer_ms,
            "attach": res.attach_ms,
            "total": res.total_ms,
        });
        {
            let mut tel = self
                .counters
                .telemetry
                .lock()
                .expect("telemetry mutex poisoned");
            if res.ok && res.bytes > 0 {
                tel.bytes_with_duration = tel.bytes_with_duration.saturating_add(res.bytes);
                tel.secs_total += transfer_secs;
            }
            tel.last = Some(LastTransferStats {
                src: src.name.clone(),
                dst: dst.name.clone(),
                transport: res.transport.clone(),
                bytes: res.bytes,
                gb_per_s: last_gb_per_s,
                stage_ms,
                outcome: res.outcome.clone(),
            });
        }

        self.emit_log(key, src, dst, &res);

        // Publish result to waiters, then drop cleanup (which removes key & releases inflight).
        cleanup.finished = true;
        let _ = tx.send(Some(res.clone()));
        drop(cleanup);

        FetchOutcome::Leader(res)
    }

    fn emit_log(&self, key: &str, src: &BackendSpec, dst: &BackendSpec, res: &PeerFetchResult) {
        let Some(ref log_fn) = self.log_fn else {
            return;
        };
        let gb_per_s = if res.bytes > 0 && res.total_ms > 0.0 {
            let secs = res.total_ms / 1000.0;
            Some(((res.bytes as f64 / (1024.0 * 1024.0 * 1024.0)) / secs * 1000.0).round() / 1000.0)
        } else {
            None
        };
        let stage_ms = json!({
            "offer": res.offer_ms,
            "transfer": res.transfer_ms,
            "attach": res.attach_ms,
            "total": res.total_ms,
        });
        log_fn(json!({
            "event": "peer_fetch",
            "key": key,
            "src": src.name,
            "dst": dst.name,
            "transport": res.transport,
            "bytes": res.bytes,
            "stage_ms": stage_ms,
            "gb_per_s": gb_per_s,
            "outcome": res.outcome,
        }));
    }

    pub fn active_count(&self) -> usize {
        self.in_flight
            .lock()
            .expect("in_flight mutex poisoned")
            .len()
    }

    /// Snapshot for `/stats.json["cluster"]["peer_fetch"]`.
    pub fn stats(&self) -> Value {
        let stage_map = {
            let stages = self
                .counters
                .failed_by_stage
                .lock()
                .expect("failed_by_stage mutex poisoned");
            let mut map = Map::new();
            for (k, v) in stages.iter() {
                map.insert(k.clone(), json!(*v));
            }
            map
        };
        let (bytes_per_s, gb_per_s, last_val) = {
            let tel = self
                .counters
                .telemetry
                .lock()
                .expect("telemetry mutex poisoned");
            let (bps, gbps) = compute_transfer_rates(tel.bytes_with_duration, tel.secs_total);
            let last_val = match tel.last {
                Some(ref last) => json!({
                    "src": last.src,
                    "dst": last.dst,
                    "transport": last.transport,
                    "bytes": last.bytes,
                    "gb_per_s": last.gb_per_s,
                    "stage_ms": last.stage_ms,
                    "outcome": last.outcome,
                }),
                None => Value::Null,
            };
            (bps, gbps, last_val)
        };
        json!({
            "total": self.counters.total.load(Ordering::Relaxed),
            "imported": self.counters.imported.load(Ordering::Relaxed),
            "rdma": self.counters.rdma.load(Ordering::Relaxed),
            "relay": self.counters.relay.load(Ordering::Relaxed),
            "fallback": self.counters.fallback.load(Ordering::Relaxed),
            "failed": self.counters.failed.load(Ordering::Relaxed),
            "bytes_total": self.counters.bytes_total.load(Ordering::Relaxed),
            "bytes_per_s": bytes_per_s,
            "gb_per_s": gb_per_s,
            "active": self.active_count(),
            "failed_by_stage": Value::Object(stage_map),
            "last": last_val,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::convert::Infallible;
    use std::sync::atomic::AtomicBool;
    use http::HeaderValue;
    use hyper::server::conn::http1 as server_http1;
    use hyper::service::service_fn;
    use hyper::Response;
    use tokio::net::TcpListener;
    use tokio::sync::Notify;

    #[derive(Clone)]
    struct MockInternal {
        key: Option<String>,
        src_mode: Arc<Mutex<(u16, Value, Option<String>)>>,
        dst_mode: Arc<Mutex<(u16, Value, Option<String>)>>,
        src_name: String,
    }

    impl MockInternal {
        fn ok(build_id: &str, cache_rdma: bool, src_name: &str) -> Self {
            let payload = json!({
                "mode": "tp1",
                "n": 0,
                "high_water": 0,
                "state": "idle",
                "role": "none",
                "peers": 0,
                "in_flight": 0,
                "stalled_ms": 0,
                "quarantined": false,
                "admitting": true,
                "failure": "",
                "failure_rank": null,
                "progress": 0,
                "build_id": build_id,
                "cache_rdma": cache_rdma,
            });
            Self {
                key: Some("internal-secret".to_string()),
                src_mode: Arc::new(Mutex::new((200, payload.clone(), None))),
                dst_mode: Arc::new(Mutex::new((200, payload, None))),
                src_name: src_name.to_string(),
            }
        }
    }

    #[async_trait]
    impl InternalApi for MockInternal {
        async fn call(
            &self,
            backend: &BackendSpec,
            _method: &str,
            _path: &str,
            _payload: Option<&Value>,
            _timeout: Duration,
        ) -> (u16, Option<Value>, Option<String>) {
            let lock = if backend.name == self.src_name {
                &self.src_mode
            } else {
                &self.dst_mode
            };
            let (st, val, err) = lock.lock().unwrap().clone();
            (st, Some(val), err)
        }

        fn current_key(&self) -> Option<String> {
            self.key.clone()
        }
    }

    fn backend_spec(name: &str, port: u16, box_name: &str) -> BackendSpec {
        BackendSpec {
            name: name.to_string(),
            url: format!("http://127.0.0.1:{port}"),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port,
            box_name: box_name.to_string(),
            mem_total_gb: None,
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        }
    }

    fn link_s1_s2() -> RdmaLinkConfig {
        RdmaLinkConfig {
            a: "studio1".to_string(),
            a_dev: "rdma_en2".to_string(),
            a_ip: "10.254.12.1".to_string(),
            b: "studio2".to_string(),
            b_dev: "rdma_en2".to_string(),
            b_ip: "10.254.12.2".to_string(),
        }
    }

    #[derive(Default)]
    struct StubEvents {
        unpins: Mutex<Vec<String>>,
        exports: AtomicU64,
        imports: AtomicU64,
        rdma_pulls: AtomicU64,
        auth_seen: Mutex<Vec<String>>,
    }

    async fn spawn_mock_backend<F, Fut>(handler: F) -> (u16, tokio::task::JoinHandle<()>)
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

    fn props_response(server_version: &str, enabled: bool, http: bool, rdma: bool) -> Response<Full<Bytes>> {
        let body = json!({
            "settings": { "version": server_version },
            "cache_transfer": {
                "enabled": enabled,
                "http": http,
                "rdma": rdma,
            }
        });
        Response::builder()
            .status(200)
            .header("Content-Type", "application/json")
            .body(Full::new(Bytes::from(body.to_string())))
            .unwrap()
    }

    #[tokio::test]
    async fn rdma_happy_path_offer_pull_and_clean_unpin() {
        let src_events = Arc::new(StubEvents::default());
        let src_ev = Arc::clone(&src_events);
        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let ev = Arc::clone(&src_ev);
            async move {
                let path = req.uri().path().to_string();
                let query = req.uri().query().unwrap_or("").to_string();
                if path == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("b1", true, true, true);
                }
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                ev.auth_seen.lock().unwrap().push(auth);
                let body = req.into_body().collect().await.unwrap().to_bytes();

                if path == "/v1/cache/rdma/offer" {
                    let v: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(v["peer_id"], "studio2");
                    assert!(v.get("dst_box").is_none());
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
                if path == "/v1/cache/rdma/offer/tx-1" {
                    ev.unpins.lock().unwrap().push(query);
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from_static(b"{\"unpinned\":true}")))
                        .unwrap();
                }
                Response::builder()
                    .status(404)
                    .body(Full::new(Bytes::from_static(b"{}")))
                    .unwrap()
            }
        })
        .await;

        let dst_events = Arc::new(StubEvents::default());
        let dst_ev = Arc::clone(&dst_events);
        let (dst_port, dst_task) = spawn_mock_backend(move |req| {
            let ev = Arc::clone(&dst_ev);
            async move {
                let path = req.uri().path().to_string();
                if path == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("b1", true, true, true);
                }
                let body = req.into_body().collect().await.unwrap().to_bytes();
                if path == "/v1/cache/rdma/pull" {
                    let v: Value = serde_json::from_slice(&body).unwrap();
                    assert!(v.get("src_control_url").is_none());
                    assert!(v.get("src_box").is_none());
                    assert_eq!(v["peer_id"], "studio1");
                    assert_eq!(v["rdma_dev"], "rdma_en2");
                    ev.rdma_pulls.fetch_add(1, Ordering::SeqCst);
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from_static(
                            b"{\"status\":\"imported\",\"bytes\":4096,\"rdma_ms\":0.7,\"attach_ms\":0.2}",
                        )))
                        .unwrap();
                }
                Response::builder()
                    .status(404)
                    .body(Full::new(Bytes::from_static(b"{}")))
                    .unwrap()
            }
        })
        .await;

        let internal: Arc<dyn InternalApi> = Arc::new(MockInternal::ok("b1", true, "S1"));
        let transport = RdmaTransport::new(vec![link_s1_s2()], Some(internal), 5000)
            .with_cache_transfer_key(Some("transfer-secret".to_string()));
        let src = backend_spec("S1", src_port, "studio1");
        let dst = backend_spec("S2", dst_port, "studio2");
        let mut client_hdrs = HeaderMap::new();
        client_hdrs.insert("authorization", HeaderValue::from_static("Bearer client-tok"));

        let res = transport
            .transfer(
                &src,
                &dst,
                "sess-1",
                &client_hdrs,
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .await;

        assert!(res.ok);
        assert_eq!(res.transport, "rdma");
        assert_eq!(res.outcome, "imported");
        assert_eq!(res.bytes, 4096);
        assert_eq!(dst_events.rdma_pulls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *src_events.unpins.lock().unwrap(),
            vec!["clean=1".to_string()]
        );
        // Must use cache_transfer_key, never client token or internal_key!
        assert!(src_events
            .auth_seen
            .lock()
            .unwrap()
            .iter()
            .all(|h| h == "Bearer transfer-secret"));

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn rdma_terminal_outcomes_never_fall_back_to_relay() {
        for (case_name, offer_status, offer_body, pull_status, pull_body, expect_mem) in [
            (
                "cache_miss",
                404,
                r#"{"error":{"reason":"cache_miss"}}"#,
                200,
                "{}",
                false,
            ),
            (
                "import_no_room",
                200,
                r#"{"transfer_id":"tx-1","server_version":"b1","byte_len":1024,"rdma_dev":"rdma_en2","expires_ms":10000}"#,
                400,
                r#"{"error":{"reason":"import_no_room"}}"#,
                true,
            ),
            (
                "mixed_build_on_pull",
                200,
                r#"{"transfer_id":"tx-1","server_version":"b1","byte_len":1024,"rdma_dev":"rdma_en2","expires_ms":10000}"#,
                409,
                r#"{"error":{"reason":"version_mismatch"}}"#,
                false,
            ),
        ] {
            let src_ev = Arc::new(StubEvents::default());
            let src_ev_c = Arc::clone(&src_ev);
            let offer_body_s = offer_body.to_string();
            let (src_port, src_task) = spawn_mock_backend(move |req| {
                let ev = Arc::clone(&src_ev_c);
                let ob = offer_body_s.clone();
                async move {
                    let path = req.uri().path().to_string();
                    let _ = req.into_body().collect().await;
                    if path == "/props" {
                        return props_response("b1", true, true, true);
                    }
                    if path == "/v1/cache/rdma/offer" {
                        return Response::builder()
                            .status(offer_status)
                            .body(Full::new(Bytes::from(ob)))
                            .unwrap();
                    }
                    if path.starts_with("/v1/cache/rdma/offer/") {
                        ev.unpins.lock().unwrap().push("unpinned".to_string());
                        return Response::builder()
                            .status(200)
                            .body(Full::new(Bytes::from_static(b"{}")))
                            .unwrap();
                    }
                    // If relay were called, it would hit /v1/cache/export!
                    ev.exports.fetch_add(1, Ordering::SeqCst);
                    Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from_static(b"relay-data")))
                        .unwrap()
                }
            })
            .await;

            let pull_body_s = pull_body.to_string();
            let (dst_port, dst_task) = spawn_mock_backend(move |req| {
                let pb = pull_body_s.clone();
                async move {
                    let path = req.uri().path().to_string();
                    let _ = req.into_body().collect().await;
                    if path == "/props" {
                        return props_response("b1", true, true, true);
                    }
                    if path == "/v1/cache/rdma/pull" {
                        return Response::builder()
                            .status(pull_status)
                            .body(Full::new(Bytes::from(pb)))
                            .unwrap();
                    }
                    Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from_static(b"{}")))
                        .unwrap()
                }
            })
            .await;

            let internal: Arc<dyn InternalApi> = Arc::new(MockInternal::ok("b1", true, "S1"));
            let auto = AutoTransport::new(
                TransportMode::Auto,
                RdmaTransport::new(vec![link_s1_s2()], Some(internal.clone()), 5000),
                RelayTransport::new(Some(internal), 50_000_000),
            );
            let src = backend_spec("S1", src_port, "studio1");
            let dst = backend_spec("S2", dst_port, "studio2");

            let (res, fell_back) = auto
                .transfer_with_meta(
                    &src,
                    &dst,
                    "sess",
                    &HeaderMap::new(),
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await;
            assert!(!res.ok, "{case_name}: expected failure");
            assert!(res.terminal, "{case_name}: must be terminal");
            assert!(!fell_back, "{case_name}: must NOT fall back to relay");
            assert_eq!(res.memory_refused, expect_mem, "{case_name}");
            assert_eq!(
                src_ev.exports.load(Ordering::SeqCst),
                0,
                "{case_name}: relay export must never be called"
            );

            src_task.abort();
            dst_task.abort();
        }
    }

    #[tokio::test]
    async fn rdma_unmodified_route_404_or_501_unpins_and_falls_back_to_relay() {
        for status in [404u16, 501u16] {
            let src_ev = Arc::new(StubEvents::default());
            let src_ev_c = Arc::clone(&src_ev);
            let (src_port, src_task) = spawn_mock_backend(move |req| {
                let ev = Arc::clone(&src_ev_c);
                async move {
                    let path = req.uri().path().to_string();
                    let _ = req.into_body().collect().await;
                    if path == "/props" {
                        return props_response("b1", true, true, true);
                    }
                    if path == "/v1/cache/rdma/offer" {
                        return Response::builder()
                            .status(status)
                            .body(Full::new(Bytes::from_static(b"{\"error\":\"not found\"}")))
                            .unwrap();
                    }
                    if path == "/v1/cache/export" {
                        ev.exports.fetch_add(1, Ordering::SeqCst);
                        return Response::builder()
                            .status(200)
                            .header("Content-Length", "11")
                            .body(Full::new(Bytes::from_static(b"KV-ENVELOPE")))
                            .unwrap();
                    }
                    Response::builder()
                        .status(404)
                        .body(Full::new(Bytes::from_static(b"{}")))
                        .unwrap()
                }
            })
            .await;

            let dst_ev = Arc::new(StubEvents::default());
            let dst_ev_c = Arc::clone(&dst_ev);
            let (dst_port, dst_task) = spawn_mock_backend(move |req| {
                let ev = Arc::clone(&dst_ev_c);
                async move {
                    let path = req.uri().path().to_string();
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    if path == "/props" {
                        return props_response("b1", true, true, true);
                    }
                    if path == "/v1/cache/import" {
                        ev.imports.fetch_add(1, Ordering::SeqCst);
                        assert_eq!(body.as_ref(), b"KV-ENVELOPE");
                        return Response::builder()
                            .status(200)
                            .body(Full::new(Bytes::from_static(b"{\"status\":\"imported\"}")))
                            .unwrap();
                    }
                    Response::builder()
                        .status(404)
                        .body(Full::new(Bytes::from_static(b"{}")))
                        .unwrap()
                }
            })
            .await;

            let internal: Arc<dyn InternalApi> = Arc::new(MockInternal::ok("b1", true, "S1"));
            let auto = AutoTransport::new(
                TransportMode::Auto,
                RdmaTransport::new(vec![link_s1_s2()], Some(internal.clone()), 5000),
                RelayTransport::new(Some(internal), 50_000_000),
            );
            let src = backend_spec("S1", src_port, "studio1");
            let dst = backend_spec("S2", dst_port, "studio2");

            let (res, fell_back) = auto
                .transfer_with_meta(
                    &src,
                    &dst,
                    "sess",
                    &HeaderMap::new(),
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await;
            assert!(res.ok);
            assert!(fell_back);
            assert_eq!(res.transport, "relay");
            assert_eq!(src_ev.exports.load(Ordering::SeqCst), 1);
            assert_eq!(dst_ev.imports.load(Ordering::SeqCst), 1);

            src_task.abort();
            dst_task.abort();
        }
    }

    #[tokio::test]
    async fn rdma_cancelled_future_triggers_detached_drop_clean_zero_unpin() {
        let unpin_notify = Arc::new(Notify::new());
        let unpin_notify_c = Arc::clone(&unpin_notify);
        let unpin_queries = Arc::new(Mutex::new(Vec::<String>::new()));
        let unpin_queries_c = Arc::clone(&unpin_queries);

        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let unpin_notify = Arc::clone(&unpin_notify_c);
            let unpin_queries = Arc::clone(&unpin_queries_c);
            async move {
                let path = req.uri().path().to_string();
                let query = req.uri().query().unwrap_or("").to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    return props_response("b1", true, true, true);
                }
                if path == "/v1/cache/rdma/offer" {
                    let body = json!({
                        "transfer_id": "tx-cancel",
                        "server_version": "b1",
                        "byte_len": 4096,
                        "rdma_dev": "rdma_en2",
                        "expires_ms": 20000
                    });
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                        .unwrap();
                }
                if path == "/v1/cache/rdma/offer/tx-cancel" {
                    unpin_queries.lock().unwrap().push(query);
                    unpin_notify.notify_one();
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from_static(b"{}")))
                        .unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;

        let pull_entered = Arc::new(Notify::new());
        let pull_entered_c = Arc::clone(&pull_entered);
        let (dst_port, dst_task) = spawn_mock_backend(move |req| {
            let entered = Arc::clone(&pull_entered_c);
            async move {
                let path = req.uri().path().to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    return props_response("b1", true, true, true);
                }
                entered.notify_one();
                tokio::time::sleep(Duration::from_secs(10)).await;
                Response::builder().status(200).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;

        let internal: Arc<dyn InternalApi> = Arc::new(MockInternal::ok("b1", true, "S1"));
        let rdma = RdmaTransport::new(vec![link_s1_s2()], Some(internal), 5000);
        let src = backend_spec("S1", src_port, "studio1");
        let dst = backend_spec("S2", dst_port, "studio2");
        let empty_hdrs = HeaderMap::new();

        {
            let mut boxed = Box::pin(rdma.transfer(
                &src,
                &dst,
                "sess",
                &empty_hdrs,
                tokio::time::Instant::now() + Duration::from_secs(10),
            ));
            tokio::select! {
                _ = &mut boxed => panic!("should still be sleeping in pull"),
                _ = pull_entered.notified() => {}
            }
        } // `boxed` dropped here -> OfferPinGuard::Drop spawns detached DELETE ?clean=0!

        tokio::time::timeout(Duration::from_secs(2), unpin_notify.notified())
            .await
            .expect("Drop must spawn detached DELETE ?clean=0");
        assert!(unpin_queries
            .lock()
            .unwrap()
            .iter()
            .any(|q| q == "clean=0"));

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn relay_early_refusal_short_export_and_timeout() {
        // 1. Early 400 import_no_room while streaming 3 MB export.
        let (src_port, src_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let _ = req.into_body().collect().await;
            if path == "/props" {
                return props_response("b1", true, true, false);
            }
            let big = vec![b'Z'; 3 * 1024 * 1024];
            Response::builder()
                .status(200)
                .header("Content-Length", big.len().to_string())
                .header("X-Cache-Import-Peak", "999999")
                .body(Full::new(Bytes::from(big)))
                .unwrap()
        })
        .await;

        let saw_peak = Arc::new(AtomicBool::new(false));
        let saw_peak_c = Arc::clone(&saw_peak);
        let (dst_port, dst_task) = spawn_mock_backend(move |req| {
            let sp = Arc::clone(&saw_peak_c);
            async move {
                if req.uri().path() == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("b1", true, true, false);
                }
                if req
                    .headers()
                    .get("x-cache-import-peak")
                    .and_then(|v| v.to_str().ok())
                    == Some("999999")
                {
                    sp.store(true, Ordering::SeqCst);
                }
                // Respond immediately without reading body!
                Response::builder()
                    .status(400)
                    .body(Full::new(Bytes::from_static(
                        b"{\"error\":{\"reason\":\"import_no_room\"}}",
                    )))
                    .unwrap()
            }
        })
        .await;

        let relay = RelayTransport::new(None, 50_000_000);
        let src = backend_spec("S1", src_port, "studio1");
        let dst = backend_spec("S2", dst_port, "studio2");
        let res = relay
            .transfer(
                &src,
                &dst,
                "sess-early",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .await;
        assert!(!res.ok);
        assert!(res.terminal);
        assert!(res.memory_refused);
        assert_eq!(res.outcome, "import_400");
        assert!(saw_peak.load(Ordering::SeqCst));

        // 2. Short export (raw TCP writes declared Content-Length 10000, sends only 100 bytes).
        let short_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let short_port = short_listener.local_addr().unwrap().port();
        let short_task = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let props_json = r#"{"settings":{"version":"b1"},"cache_transfer":{"enabled":true,"http":true,"rdma":false}}"#;
            let props_hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                props_json.len(),
                props_json
            );
            for _ in 0..3 {
                if let Ok((mut s, _)) = short_listener.accept().await {
                    let mut buf = [0u8; 1024];
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    if req_str.starts_with("GET /props ") {
                        let _ = s.write_all(props_hdr.as_bytes()).await;
                    } else {
                        let _ = s
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 10000\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        let _ = s.write_all(&[b'A'; 100]).await;
                    }
                    let _ = s.shutdown().await;
                }
            }
        });
        let (dst2_port, dst2_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let _ = req.into_body().collect().await;
            if path == "/props" {
                return props_response("b1", true, true, false);
            }
            Response::builder()
                .status(200)
                .body(Full::new(Bytes::from_static(b"{}")))
                .unwrap()
        })
        .await;
        let res_short = relay
            .transfer(
                &backend_spec("S1", short_port, "studio1"),
                &backend_spec("S2", dst2_port, "studio2"),
                "sess-short",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .await;
        assert!(!res_short.ok);
        assert_eq!(res_short.outcome, "relay_short", "res_short={res_short:?}");
        assert_eq!(res_short.bytes, 0);

        // 3. Deadline timeout on slow export.
        let (slow_port, slow_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let _ = req.into_body().collect().await;
            if path == "/props" {
                return props_response("b1", true, true, false);
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
            Response::builder()
                .status(200)
                .header("Content-Length", "5")
                .body(Full::new(Bytes::from_static(b"hello")))
                .unwrap()
        })
        .await;
        let res_to = relay
            .transfer(
                &backend_spec("S1", slow_port, "studio1"),
                &backend_spec("S2", dst2_port, "studio2"),
                "sess-to",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_millis(80),
            )
            .await;
        assert!(!res_to.ok);
        assert_eq!(res_to.outcome, "export_timeout");

        src_task.abort();
        dst_task.abort();
        short_task.abort();
        dst2_task.abort();
        slow_task.abort();
    }

    struct CountingTracker {
        counts: Mutex<HashMap<String, usize>>,
    }

    impl CountingTracker {
        fn new() -> Self {
            Self {
                counts: Mutex::new(HashMap::new()),
            }
        }
        fn get(&self, name: &str) -> usize {
            *self.counts.lock().unwrap().get(name).unwrap_or(&0)
        }
    }

    impl InflightTracker for CountingTracker {
        fn acquire(&self, backend_name: &str) {
            *self.counts.lock().unwrap().entry(backend_name.to_string()).or_insert(0) += 1;
        }
        fn release(&self, backend_name: &str) {
            let mut g = self.counts.lock().unwrap();
            if let Some(v) = g.get_mut(backend_name) {
                *v = v.saturating_sub(1);
            }
        }
    }

    #[tokio::test]
    async fn coordinator_single_flight_leader_and_follower_wakeup_and_inflight_hold() {
        let export_entered = Arc::new(Notify::new());
        let export_proceed = Arc::new(Notify::new());
        let export_entered_c = Arc::clone(&export_entered);
        let export_proceed_c = Arc::clone(&export_proceed);
        let exports = Arc::new(AtomicU64::new(0));
        let exports_c = Arc::clone(&exports);

        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let entered = Arc::clone(&export_entered_c);
            let proceed = Arc::clone(&export_proceed_c);
            let exps = Arc::clone(&exports_c);
            async move {
                let path = req.uri().path().to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    return props_response("b1", true, true, false);
                }
                exps.fetch_add(1, Ordering::SeqCst);
                entered.notify_one();
                proceed.notified().await;
                Response::builder()
                    .status(200)
                    .header("Content-Length", "7")
                    .body(Full::new(Bytes::from_static(b"KV-DATA")))
                    .unwrap()
            }
        })
        .await;

        let imports = Arc::new(AtomicU64::new(0));
        let imports_c = Arc::clone(&imports);
        let (dst_port, dst_task) = spawn_mock_backend(move |req| {
            let imps = Arc::clone(&imports_c);
            async move {
                let path = req.uri().path().to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    return props_response("b1", true, true, false);
                }
                imps.fetch_add(1, Ordering::SeqCst);
                Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from_static(b"{\"status\":\"imported\"}")))
                    .unwrap()
            }
        })
        .await;

        let tracker = Arc::new(CountingTracker::new());
        let auto = Arc::new(AutoTransport::new(
            TransportMode::Relay,
            RdmaTransport::new(vec![], None, 5000),
            RelayTransport::new(None, 50_000_000),
        ));
        let coord = Arc::new(
            PeerFetchCoordinator::new(auto, 5.0)
                .with_inflight_tracker(Arc::clone(&tracker) as Arc<dyn InflightTracker>),
        );

        let src = backend_spec("S1", src_port, "studio1");
        let dst = backend_spec("S2", dst_port, "studio2");

        let c1 = Arc::clone(&coord);
        let s1 = src.clone();
        let d1 = dst.clone();
        let leader_task = tokio::spawn(async move {
            c1.fetch_or_wait("key-sf", "sid-sf", &s1, &d1, &HeaderMap::new(), None, false)
                .await
        });

        tokio::time::timeout(Duration::from_secs(2), export_entered.notified())
            .await
            .expect("leader should enter export");
        assert_eq!(tracker.get("S1"), 1);
        assert_eq!(coord.active_count(), 1);

        let c2 = Arc::clone(&coord);
        let s2 = src.clone();
        let d2 = dst.clone();
        let follower_task = tokio::spawn(async move {
            c2.fetch_or_wait("key-sf", "sid-sf", &s2, &d2, &HeaderMap::new(), None, false)
                .await
        });

        tokio::time::sleep(Duration::from_millis(30)).await;
        export_proceed.notify_one();

        let (o1, o2) = tokio::join!(leader_task, follower_task);
        let o1 = o1.unwrap();
        let o2 = o2.unwrap();
        assert!(matches!(o1, FetchOutcome::Leader(ref r) if r.ok));
        assert!(matches!(o2, FetchOutcome::WaitedImported(ref r) if r.ok));
        assert_eq!(exports.load(Ordering::SeqCst), 1);
        assert_eq!(imports.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.get("S1"), 0);

        let st = coord.stats();
        assert_eq!(st["total"], 1);
        assert_eq!(st["imported"], 1);
        assert_eq!(st["relay"], 1);
        assert_eq!(st["bytes_total"], 7);
        assert!(st["bytes_per_s"].as_f64().is_some_and(|v| v > 0.0));
        assert!(st["gb_per_s"].as_f64().is_some_and(|v| v > 0.0));
        assert_eq!(st["last"]["src"], "S1");
        assert_eq!(st["last"]["dst"], "S2");
        assert_eq!(st["last"]["transport"], "relay");
        assert_eq!(st["last"]["bytes"], 7);
        assert_eq!(st["last"]["outcome"], "imported");
        assert!(st["last"]["gb_per_s"].as_f64().is_some_and(|v| v > 0.0));
        assert!(st["last"]["stage_ms"]["total"].is_number());

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn rdma_inflight_held_across_delete_clean0_on_timeout_and_cancel() {
        // 1. Pull timeout: inflight stays > 0 until inline DELETE ?clean=0 finishes.
        let unpin_entered = Arc::new(Notify::new());
        let unpin_proceed = Arc::new(Notify::new());
        let unpin_queries = Arc::new(Mutex::new(Vec::<String>::new()));

        let unpin_entered_c = Arc::clone(&unpin_entered);
        let unpin_proceed_c = Arc::clone(&unpin_proceed);
        let unpin_queries_c = Arc::clone(&unpin_queries);
        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let entered = Arc::clone(&unpin_entered_c);
            let proceed = Arc::clone(&unpin_proceed_c);
            let queries = Arc::clone(&unpin_queries_c);
            async move {
                let path = req.uri().path().to_string();
                let query = req.uri().query().unwrap_or("").to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    return props_response("b1", true, true, true);
                }
                if path == "/v1/cache/rdma/offer" {
                    let body = json!({
                        "transfer_id": "tx-barrier",
                        "server_version": "b1",
                        "byte_len": 4096,
                        "rdma_dev": "rdma_en2",
                        "expires_ms": 20000
                    });
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                        .unwrap();
                }
                if path == "/v1/cache/rdma/offer/tx-barrier" {
                    queries.lock().unwrap().push(query);
                    entered.notify_one();
                    proceed.notified().await;
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from_static(b"{\"unpinned\":true}")))
                        .unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;

        let pull_entered = Arc::new(Notify::new());
        let pull_count = Arc::new(AtomicU64::new(0));
        let pull_entered_c = Arc::clone(&pull_entered);
        let pull_count_c = Arc::clone(&pull_count);
        let (dst_port, dst_task) = spawn_mock_backend(move |req| {
            let entered = Arc::clone(&pull_entered_c);
            let cnt = Arc::clone(&pull_count_c);
            async move {
                let path = req.uri().path().to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    return props_response("b1", true, true, true);
                }
                if cnt.fetch_add(1, Ordering::SeqCst) == 1 {
                    entered.notify_one();
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
                Response::builder().status(200).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;

        let tracker = Arc::new(CountingTracker::new());
        let internal: Arc<dyn InternalApi> = Arc::new(MockInternal::ok("b1", true, "S1"));
        let auto = Arc::new(AutoTransport::new(
            TransportMode::Rdma,
            RdmaTransport::new(vec![link_s1_s2()], Some(internal.clone()), 5000),
            RelayTransport::new(Some(internal), 50_000_000),
        ));
        let coord = Arc::new(
            PeerFetchCoordinator::new(auto, 0.15)
                .with_inflight_tracker(Arc::clone(&tracker) as Arc<dyn InflightTracker>),
        );

        let before_stats = coord.stats();
        assert!(before_stats["last"].is_null());
        assert!(before_stats["bytes_per_s"].is_null());
        assert!(before_stats["gb_per_s"].is_null());

        let src = backend_spec("S1", src_port, "studio1");
        let dst = backend_spec("S2", dst_port, "studio2");

        let c1 = Arc::clone(&coord);
        let s1 = src.clone();
        let d1 = dst.clone();
        let timeout_task = tokio::spawn(async move {
            c1.fetch_or_wait(
                "key-to",
                "sid-to",
                &s1,
                &d1,
                &HeaderMap::new(),
                Some(Duration::from_millis(120)),
                true,
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(2), unpin_entered.notified())
            .await
            .expect("pull timeout should trigger DELETE ?clean=0");
        // Inflight MUST remain > 0 on both src and dst while DELETE ?clean=0 is running!
        assert_eq!(tracker.get("S1"), 1);
        assert_eq!(tracker.get("S2"), 1);

        unpin_proceed.notify_one();
        let out = timeout_task.await.unwrap();
        assert!(!out.is_imported());
        assert_eq!(out.result().unwrap().outcome, "pull_timeout");
        assert_eq!(tracker.get("S1"), 0);
        assert_eq!(tracker.get("S2"), 0);
        assert_eq!(*unpin_queries.lock().unwrap(), vec!["clean=0".to_string()]);

        let after_stats = coord.stats();
        assert_eq!(after_stats["last"]["src"], "S1");
        assert_eq!(after_stats["last"]["dst"], "S2");
        assert_eq!(after_stats["last"]["transport"], "rdma");
        assert_eq!(after_stats["last"]["outcome"], "pull_timeout");
        assert!(after_stats["last"]["gb_per_s"].is_null());

        // 2. Cancelled future: Drop detached DELETE ?clean=0 task still holds inflight!
        unpin_queries.lock().unwrap().clear();
        let empty_hdrs = HeaderMap::new();
        {
            let mut fut = Box::pin(coord.fetch_or_wait(
                "key-cancel",
                "sid-cancel",
                &src,
                &dst,
                &empty_hdrs,
                Some(Duration::from_secs(10)),
                true,
            ));
            tokio::select! {
                _ = &mut fut => panic!("should still be waiting on pull"),
                _ = pull_entered.notified() => {}
            }
        } // Drop future mid-pull -> OfferPinGuard::drop spawns detached DELETE ?clean=0 holding Arc<InflightGuard>!

        tokio::time::timeout(Duration::from_secs(2), unpin_entered.notified())
            .await
            .expect("cancelled future must spawn detached DELETE ?clean=0");
        assert_eq!(tracker.get("S1"), 1, "src inflight must stay held during detached DELETE");
        assert_eq!(tracker.get("S2"), 1, "dst inflight must stay held during detached DELETE");

        unpin_proceed.notify_one();
        for _ in 0..50 {
            if tracker.get("S1") == 0 && tracker.get("S2") == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(tracker.get("S1"), 0);
        assert_eq!(tracker.get("S2"), 0);
        assert_eq!(*unpin_queries.lock().unwrap(), vec!["clean=0".to_string()]);

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn rdma_pull_5xx_and_bad_json_send_clean0_while_pre_dma_rejections_send_clean1() {
        for (case, pull_status, pull_body, expected_clean, expected_outcome) in [
            ("pull_500", 500u16, r#"{"error":"internal"}"#, "clean=0", "pull_500"),
            ("pull_502", 502u16, r#"bad gateway"#, "clean=0", "pull_502"),
            ("pull_504", 504u16, r#"gateway timeout"#, "clean=0", "pull_504"),
            ("pull_bad_json", 200u16, r#"{"status":"imported""#, "clean=0", "pull_bad_json"),
            ("pull_404", 404u16, r#"{"error":"not found"}"#, "clean=1", "pull_404"),
            (
                "pull_409",
                409u16,
                r#"{"error":{"reason":"duplicate"}}"#,
                "clean=1",
                "pull_409",
            ),
            (
                "pull_507",
                507u16,
                r#"{"error":{"reason":"import_no_room"}}"#,
                "clean=1",
                "import_no_room",
            ),
        ] {
            let unpin_queries = Arc::new(Mutex::new(Vec::<String>::new()));
            let unpin_queries_c = Arc::clone(&unpin_queries);
            let (src_port, src_task) = spawn_mock_backend(move |req| {
                let queries = Arc::clone(&unpin_queries_c);
                async move {
                    let path = req.uri().path().to_string();
                    let query = req.uri().query().unwrap_or("").to_string();
                    let _ = req.into_body().collect().await;
                    if path == "/props" {
                        return props_response("b1", true, true, true);
                    }
                    if path == "/v1/cache/rdma/offer" {
                        let body = json!({
                            "transfer_id": "tx-status",
                            "server_version": "b1",
                            "byte_len": 4096,
                            "rdma_dev": "rdma_en2",
                            "expires_ms": 20000
                        });
                        return Response::builder()
                            .status(200)
                            .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                            .unwrap();
                    }
                    if path == "/v1/cache/rdma/offer/tx-status" {
                        queries.lock().unwrap().push(query);
                        return Response::builder()
                            .status(200)
                            .body(Full::new(Bytes::from_static(b"{}")))
                            .unwrap();
                    }
                    Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
                }
            })
            .await;

            let body_s = pull_body.to_string();
            let (dst_port, dst_task) = spawn_mock_backend(move |req| {
                let b = body_s.clone();
                async move {
                    let path = req.uri().path().to_string();
                    let _ = req.into_body().collect().await;
                    if path == "/props" {
                        return props_response("b1", true, true, true);
                    }
                    Response::builder()
                        .status(pull_status)
                        .body(Full::new(Bytes::from(b)))
                        .unwrap()
                }
            })
            .await;

            let internal: Arc<dyn InternalApi> = Arc::new(MockInternal::ok("b1", true, "S1"));
            let rdma = RdmaTransport::new(vec![link_s1_s2()], Some(internal), 5000);
            let src = backend_spec("S1", src_port, "studio1");
            let dst = backend_spec("S2", dst_port, "studio2");

            let res = rdma
                .transfer(
                    &src,
                    &dst,
                    "sess",
                    &HeaderMap::new(),
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await;
            assert!(!res.ok, "{case}");
            assert_eq!(res.outcome, expected_outcome, "{case}");
            assert_eq!(
                *unpin_queries.lock().unwrap(),
                vec![expected_clean.to_string()],
                "{case}"
            );

            src_task.abort();
            dst_task.abort();
        }
    }

    #[tokio::test]
    async fn dst_connect_failures_mark_dst_failed_in_rdma_and_relay() {
        async fn spawn_props_then_close(props_count: usize) -> (u16, tokio::task::JoinHandle<()>) {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = l.local_addr().unwrap().port();
            let task = tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let props_json = r#"{"settings":{"version":"b1"},"cache_transfer":{"enabled":true,"http":true,"rdma":true}}"#;
                let props_hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    props_json.len(),
                    props_json
                );
                for _ in 0..props_count {
                    if let Ok((mut s, _)) = l.accept().await {
                        let mut buf = [0u8; 1024];
                        let _ = s.read(&mut buf).await;
                        let _ = s.write_all(props_hdr.as_bytes()).await;
                        let _ = s.shutdown().await;
                    }
                }
                drop(l);
            });
            (port, task)
        }

        let unpin_queries = Arc::new(Mutex::new(Vec::<String>::new()));
        let unpin_queries_c = Arc::clone(&unpin_queries);
        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let queries = Arc::clone(&unpin_queries_c);
            async move {
                let path = req.uri().path().to_string();
                let query = req.uri().query().unwrap_or("").to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    return props_response("b1", true, true, true);
                }
                if path == "/v1/cache/rdma/offer" {
                    let body = json!({
                        "transfer_id": "tx-conn",
                        "server_version": "b1",
                        "byte_len": 4096,
                        "rdma_dev": "rdma_en2",
                        "expires_ms": 20000
                    });
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                        .unwrap();
                }
                if path == "/v1/cache/rdma/offer/tx-conn" {
                    queries.lock().unwrap().push(query);
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from_static(b"{}")))
                        .unwrap();
                }
                if path == "/v1/cache/export" {
                    return Response::builder()
                        .status(200)
                        .header("Content-Length", "7")
                        .body(Full::new(Bytes::from_static(b"KV-DATA")))
                        .unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;

        let failed = Arc::new(Mutex::new(Vec::<String>::new()));
        let failed_c = Arc::clone(&failed);
        let hook: BackendFailureHook = Arc::new(move |name, reason| {
            assert!(reason.starts_with("connect: "), "{reason}");
            failed_c.lock().unwrap().push(name.to_string());
        });

        let internal: Arc<dyn InternalApi> = Arc::new(MockInternal::ok("b1", true, "S1"));
        let rdma = RdmaTransport::new(vec![link_s1_s2()], Some(internal.clone()), 5000)
            .with_failure_hook(Arc::clone(&hook));
        let relay = RelayTransport::new(Some(internal), 50_000_000).with_failure_hook(hook);

        let src = backend_spec("S1", src_port, "studio1");
        let (dst1_port, dst1_task) = spawn_props_then_close(2).await;
        let dst1 = backend_spec("S2", dst1_port, "studio2");

        let r_rdma = rdma
            .transfer(
                &src,
                &dst1,
                "sess-c1",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert_eq!(r_rdma.outcome, "pull_error");
        assert_eq!(*unpin_queries.lock().unwrap(), vec!["clean=0".to_string()]);
        dst1_task.abort();

        let (dst2_port, dst2_task) = spawn_props_then_close(2).await;
        let dst2 = backend_spec("S2", dst2_port, "studio2");
        let r_relay = relay
            .transfer(
                &src,
                &dst2,
                "sess-c2",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert_eq!(r_relay.outcome, "import_connect_error");
        assert_eq!(*failed.lock().unwrap(), vec!["S2".to_string(), "S2".to_string()]);

        src_task.abort();
        dst2_task.abort();
    }

    #[tokio::test]
    async fn rdma_accept_handshake_and_qp_reset_self_heal() {
        let log_events = Arc::new(Mutex::new(Vec::<String>::new()));

        let src_events = Arc::clone(&log_events);
        let src_qpn = Arc::new(AtomicU64::new(100));
        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let events = Arc::clone(&src_events);
            let qpn = Arc::clone(&src_qpn);
            async move {
                let path = req.uri().path().to_string();
                if path == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("b1", true, true, true);
                }
                let body = req.into_body().collect().await.unwrap().to_bytes();
                let val: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                if path == "/v1/cache/rdma/offer" {
                    let cur = qpn.load(Ordering::SeqCst);
                    let mode = if cur == 100 { "accept" } else { "persistent" };
                    events.lock().unwrap().push(format!("src:offer:{mode}:{cur}"));
                    let resp = json!({
                        "transfer_id": format!("tx-{cur}"),
                        "build_id": "b1",
                        "byte_len": 4096,
                        "import_peak": 8192,
                        "rdma_dev": "rdma_en2",
                        "qp_mode": mode,
                        "gid": "00000000000000000000ffff0afe0c01",
                        "qpn": cur,
                        "psn": 7,
                        "regions": [{"addr": 65536, "rkey": 1, "len": 4096}],
                        "expires_ms": 20000
                    });
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
                        .unwrap();
                }
                if path == "/v1/cache/rdma/accept" {
                    if val.get("reset").and_then(Value::as_bool) == Some(true) {
                        let next = qpn.fetch_add(1, Ordering::SeqCst) + 1;
                        events.lock().unwrap().push(format!("src:accept:reset:{next}"));
                        let resp = json!({
                            "status": "init",
                            "rdma_dev": "rdma_en2",
                            "gid": "00000000000000000000ffff0afe0c01",
                            "qpn": next,
                            "psn": 7
                        });
                        return Response::builder()
                            .status(200)
                            .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
                            .unwrap();
                    }
                    let pq = val.get("peer_qpn").and_then(Value::as_u64).unwrap_or(0);
                    let cur = qpn.load(Ordering::SeqCst);
                    if cur == 100 {
                        qpn.store(101, Ordering::SeqCst);
                    }
                    events.lock().unwrap().push(format!("src:accept:peer={pq}"));
                    let resp = json!({
                        "status": "ready",
                        "rdma_dev": "rdma_en2",
                        "gid": "00000000000000000000ffff0afe0c01",
                        "qpn": cur,
                        "psn": 7
                    });
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
                        .unwrap();
                }
                if path.starts_with("/v1/cache/rdma/offer/") {
                    events.lock().unwrap().push(format!("src:del:{path}"));
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from_static(b"{\"status\":\"released\"}")))
                        .unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;

        let dst_events = Arc::clone(&log_events);
        let dst_qpn = Arc::new(AtomicU64::new(200));
        let dst_expected_peer_qpn = Arc::new(AtomicU64::new(0));
        let (dst_port, dst_task) = spawn_mock_backend(move |req| {
            let events = Arc::clone(&dst_events);
            let qpn = Arc::clone(&dst_qpn);
            let peer_qpn = Arc::clone(&dst_expected_peer_qpn);
            async move {
                let path = req.uri().path().to_string();
                if path == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("b1", true, true, true);
                }
                let body = req.into_body().collect().await.unwrap().to_bytes();
                let val: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                if path == "/v1/cache/rdma/accept" {
                    assert_eq!(
                        val.get("reset").and_then(Value::as_bool),
                        Some(true),
                        "dst:/accept must always pass reset=true to avoid PSN reuse and role ambiguity"
                    );
                    let pq = val.get("peer_qpn").and_then(Value::as_u64).unwrap_or(0);
                    peer_qpn.store(pq, Ordering::SeqCst);
                    let local = qpn.fetch_add(1, Ordering::SeqCst);
                    events.lock().unwrap().push(format!("dst:accept:peer={pq}->local={local}"));
                    let resp = json!({
                        "status": "ready",
                        "rdma_dev": "rdma_en2",
                        "gid": "00000000000000000000ffff0afe0c02",
                        "qpn": local,
                        "psn": 7
                    });
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
                        .unwrap();
                }
                if path == "/v1/cache/rdma/pull" {
                    let oqpn = val["offer"]["qpn"].as_u64().unwrap_or(0);
                    let exp = peer_qpn.load(Ordering::SeqCst);
                    events.lock().unwrap().push(format!("dst:pull:oqpn={oqpn}:exp={exp}"));
                    if oqpn != exp {
                        let err = json!({"error":{"reason":"qp_reset","message":"peer qpn mismatch"}});
                        return Response::builder()
                            .status(409)
                            .body(Full::new(Bytes::from(serde_json::to_vec(&err).unwrap())))
                            .unwrap();
                    }
                    let ok = json!({"status":"imported","bytes":4096,"rdma_ms":0.5,"attach_ms":1.0});
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&ok).unwrap())))
                        .unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;

        let internal: Arc<dyn InternalApi> = Arc::new(MockInternal::ok("b1", true, "S1"));
        let rdma = RdmaTransport::new(vec![link_s1_s2()], Some(internal), 5000);
        let src = backend_spec("S1", src_port, "studio1");
        let dst = backend_spec("S2", dst_port, "studio2");

        // Transfer 1: cold QP (qp_mode="accept") -> dst:accept -> src:accept -> pull -> delete
        let r1 = rdma
            .transfer(
                &src,
                &dst,
                "sess-1",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(r1.ok, "cold accept transfer failed: {r1:?}");
        assert_eq!(r1.bytes, 4096);

        // Transfer 2: src advertises persistent qpn=101, dst still expects 100 -> 409 qp_reset -> self-heal!
        let r2 = rdma
            .transfer(
                &src,
                &dst,
                "sess-2",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(r2.ok, "qp_reset self-heal failed: {r2:?}");
        assert_eq!(r2.bytes, 4096);

        let ev = log_events.lock().unwrap().clone();
        assert!(ev.contains(&"dst:accept:peer=100->local=200".to_string()), "events: {ev:?}");
        assert!(ev.contains(&"src:accept:peer=200".to_string()), "events: {ev:?}");
        assert!(ev.contains(&"src:accept:reset:102".to_string()), "events: {ev:?}");
        assert!(ev.contains(&"dst:accept:peer=102->local=201".to_string()), "events: {ev:?}");

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn rdma_accept_edge_cases_qp_mismatch_tp4_active_and_double_qp_reset() {
        // Case 1: src:/accept returns mismatched QPN -> accept_qp_mismatch (fallback-eligible) + clean=1.
        // Case 2: dst:/accept returns 503 rdma_tp4_active -> terminal=true + clean=1.
        // Case 3: dst:/pull returns 409 qp_reset twice -> single retry cap, outcome=qp_reset, terminal=false, clean=1.
        let mode = Arc::new(AtomicU64::new(1));
        let clean_dels = Arc::new(AtomicU64::new(0));
        let pull_calls = Arc::new(AtomicU64::new(0));

        let m_src = Arc::clone(&mode);
        let d_src = Arc::clone(&clean_dels);
        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let mode = Arc::clone(&m_src);
            let dels = Arc::clone(&d_src);
            async move {
                let path = req.uri().path().to_string();
                let query = req.uri().query().unwrap_or("").to_string();
                let body = req.into_body().collect().await.unwrap().to_bytes();
                if path == "/props" {
                    return props_response("b1", true, true, true);
                }
                let val: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let cur_mode = mode.load(Ordering::SeqCst);
                if path == "/v1/cache/rdma/offer" {
                    let qp_mode = if cur_mode == 3 { "persistent" } else { "accept" };
                    let resp = json!({
                        "transfer_id": format!("tx-edge-{cur_mode}"),
                        "server_version": "b1",
                        "byte_len": 4096,
                        "import_peak": 8192,
                        "rdma_dev": "rdma_en2",
                        "qp_mode": qp_mode,
                        "gid": "00000000000000000000ffff0afe0c01",
                        "qpn": 100,
                        "psn": 11,
                        "regions": [{"addr": 65536, "rkey": 0, "len": 4096}],
                        "expires_ms": 20000
                    });
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
                        .unwrap();
                }
                if path == "/v1/cache/rdma/accept" {
                    if val.get("reset").and_then(Value::as_bool) == Some(true) {
                        let resp = json!({
                            "status": "init",
                            "rdma_dev": "rdma_en2",
                            "gid": "00000000000000000000ffff0afe0c01",
                            "qpn": 101,
                            "psn": 22
                        });
                        return Response::builder()
                            .status(200)
                            .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
                            .unwrap();
                    }
                    let returned_qpn = if cur_mode == 1 { 999 } else { 101 };
                    let resp = json!({
                        "status": "ready",
                        "rdma_dev": "rdma_en2",
                        "gid": "00000000000000000000ffff0afe0c01",
                        "qpn": returned_qpn,
                        "psn": 22
                    });
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
                        .unwrap();
                }
                if path.starts_with("/v1/cache/rdma/offer/") {
                    if query.contains("clean=1") {
                        dels.fetch_add(1, Ordering::SeqCst);
                    }
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from_static(b"{\"status\":\"released\"}")))
                        .unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;

        let m_dst = Arc::clone(&mode);
        let p_dst = Arc::clone(&pull_calls);
        let (dst_port, dst_task) = spawn_mock_backend(move |req| {
            let mode = Arc::clone(&m_dst);
            let pulls = Arc::clone(&p_dst);
            async move {
                let path = req.uri().path().to_string();
                let _ = req.into_body().collect().await.unwrap();
                if path == "/props" {
                    return props_response("b1", true, true, true);
                }
                let cur_mode = mode.load(Ordering::SeqCst);
                if path == "/v1/cache/rdma/accept" {
                    if cur_mode == 2 {
                        let err = json!({"error":{"reason":"rdma_tp4_active","message":"tp4 active"}});
                        return Response::builder()
                            .status(503)
                            .body(Full::new(Bytes::from(serde_json::to_vec(&err).unwrap())))
                            .unwrap();
                    }
                    let resp = json!({
                        "status": "ready",
                        "rdma_dev": "rdma_en2",
                        "gid": "00000000000000000000ffff0afe0c02",
                        "qpn": 200,
                        "psn": 33
                    });
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
                        .unwrap();
                }
                if path == "/v1/cache/rdma/pull" {
                    pulls.fetch_add(1, Ordering::SeqCst);
                    let err = json!({"error":{"reason":"qp_reset","message":"persistent qp reset"}});
                    return Response::builder()
                        .status(409)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&err).unwrap())))
                        .unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;

        let internal: Arc<dyn InternalApi> = Arc::new(MockInternal::ok("b1", true, "S1"));
        let rdma = RdmaTransport::new(vec![link_s1_s2()], Some(internal), 5000);
        let src = backend_spec("S1", src_port, "studio1");
        let dst = backend_spec("S2", dst_port, "studio2");

        // Case 1: src:/accept QPN mismatch
        let r1 = rdma
            .transfer(&src, &dst, "s1", &HeaderMap::new(), tokio::time::Instant::now() + Duration::from_secs(2))
            .await;
        assert!(!r1.ok);
        assert_eq!(r1.outcome, "accept_qp_mismatch");
        assert!(!r1.terminal);

        // Case 2: dst:/accept 503 rdma_tp4_active -> terminal!
        mode.store(2, Ordering::SeqCst);
        let r2 = rdma
            .transfer(&src, &dst, "s2", &HeaderMap::new(), tokio::time::Instant::now() + Duration::from_secs(2))
            .await;
        assert!(!r2.ok);
        assert_eq!(r2.outcome, "rdma_tp4_active");
        assert!(r2.terminal);

        // Case 3: double 409 qp_reset -> single retry (2 pull calls total), fallback-eligible!
        mode.store(3, Ordering::SeqCst);
        let r3 = rdma
            .transfer(&src, &dst, "s3", &HeaderMap::new(), tokio::time::Instant::now() + Duration::from_secs(2))
            .await;
        assert!(!r3.ok);
        assert_eq!(r3.outcome, "qp_reset");
        assert!(!r3.terminal);
        assert_eq!(pull_calls.load(Ordering::SeqCst), 2);
        assert_eq!(clean_dels.load(Ordering::SeqCst), 3);

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn relay_posts_cache_export_json_body_and_uses_cache_transfer_key() {
        let src_auth = Arc::new(Mutex::new(Vec::<String>::new()));
        let dst_auth = Arc::new(Mutex::new(Vec::<String>::new()));
        let saw_export_json = Arc::new(AtomicBool::new(false));
        let saw_peak_on_import = Arc::new(AtomicBool::new(false));

        let src_auth_c = Arc::clone(&src_auth);
        let saw_export_c = Arc::clone(&saw_export_json);
        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let auths = Arc::clone(&src_auth_c);
            let saw = Arc::clone(&saw_export_c);
            async move {
                let path = req.uri().path().to_string();
                if path == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("v1.2.3", true, true, false);
                }
                assert_eq!(path, "/v1/cache/export", "unexpected export path: {path}");
                assert!(
                    req.headers().get("x-cache-export").is_none(),
                    "X-Cache-Export header must not be sent"
                );
                assert_eq!(
                    req.headers()
                        .get(http::header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok()),
                    Some("application/json")
                );
                if let Some(a) = req.headers().get("authorization").and_then(|v| v.to_str().ok()) {
                    auths.lock().unwrap().push(a.to_string());
                }
                let body = req.into_body().collect().await.unwrap().to_bytes();
                let v: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(v["session_key"], "sess-json");
                assert!(v["deadline_ms"].as_u64().unwrap_or(0) > 0);
                saw.store(true, Ordering::SeqCst);
                Response::builder()
                    .status(200)
                    .header("Content-Length", "7")
                    .header("X-Cache-Import-Peak", "4096")
                    .header("X-Cache-Tokens", "128")
                    .body(Full::new(Bytes::from_static(b"KV-BLOB")))
                    .unwrap()
            }
        })
        .await;

        let dst_auth_c = Arc::clone(&dst_auth);
        let saw_peak_c = Arc::clone(&saw_peak_on_import);
        let (dst_port, dst_task) = spawn_mock_backend(move |req| {
            let auths = Arc::clone(&dst_auth_c);
            let saw_peak = Arc::clone(&saw_peak_c);
            async move {
                let path = req.uri().path().to_string();
                if path == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("v1.2.3", true, true, false);
                }
                assert_eq!(path, "/v1/cache/import");
                if let Some(a) = req.headers().get("authorization").and_then(|v| v.to_str().ok()) {
                    auths.lock().unwrap().push(a.to_string());
                }
                if req
                    .headers()
                    .get("x-cache-import-peak")
                    .and_then(|v| v.to_str().ok())
                    == Some("4096")
                {
                    saw_peak.store(true, Ordering::SeqCst);
                }
                let _ = req.into_body().collect().await;
                Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from_static(b"{\"status\":\"imported\"}")))
                    .unwrap()
            }
        })
        .await;

        let relay = RelayTransport::new(None, 50_000_000)
            .with_cache_transfer_key(Some("transfer-secret".to_string()));
        let src = backend_spec("S1", src_port, "studio1");
        let dst = backend_spec("S2", dst_port, "studio2");
        let mut client_hdrs = HeaderMap::new();
        client_hdrs.insert("authorization", HeaderValue::from_static("Bearer client-tok"));

        let res = relay
            .transfer(
                &src,
                &dst,
                "sess-json",
                &client_hdrs,
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .await;

        assert!(res.ok, "relay failed: {res:?}");
        assert!(saw_export_json.load(Ordering::SeqCst));
        assert!(saw_peak_on_import.load(Ordering::SeqCst));
        assert_eq!(*src_auth.lock().unwrap(), vec!["Bearer transfer-secret".to_string()]);
        assert_eq!(*dst_auth.lock().unwrap(), vec!["Bearer transfer-secret".to_string()]);

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn props_gate_version_mismatch_and_disabled_refusals() {
        // 1. server_version mismatch -> mixed_build (terminal) on both RDMA and Relay.
        let (s1_port, s1_task) = spawn_mock_backend(|req| async move {
            let _ = req.into_body().collect().await;
            props_response("v1", true, true, true)
        })
        .await;
        let (s2_port, s2_task) = spawn_mock_backend(|req| async move {
            let _ = req.into_body().collect().await;
            props_response("v2", true, true, true)
        })
        .await;

        let rdma = RdmaTransport::new(vec![link_s1_s2()], None, 5000);
        let relay = RelayTransport::new(None, 50_000_000);
        let src = backend_spec("S1", s1_port, "studio1");
        let dst = backend_spec("S2", s2_port, "studio2");

        let r_rdma = rdma
            .transfer(
                &src,
                &dst,
                "sess",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!r_rdma.ok);
        assert_eq!(r_rdma.outcome, "mixed_build");
        assert!(r_rdma.terminal);

        let r_relay = relay
            .transfer(
                &src,
                &dst,
                "sess",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!r_relay.ok);
        assert_eq!(r_relay.outcome, "mixed_build");
        assert!(r_relay.terminal);

        s1_task.abort();
        s2_task.abort();

        // 2. cache_transfer.enabled=false -> cache_transfer_disabled (terminal).
        let (dis1_port, dis1_task) = spawn_mock_backend(|req| async move {
            let _ = req.into_body().collect().await;
            props_response("v1", false, false, false)
        })
        .await;
        let (dis2_port, dis2_task) = spawn_mock_backend(|req| async move {
            let _ = req.into_body().collect().await;
            props_response("v1", true, true, true)
        })
        .await;

        let dis_src = backend_spec("S1", dis1_port, "studio1");
        let dis_dst = backend_spec("S2", dis2_port, "studio2");
        let r_dis_rdma = rdma
            .transfer(
                &dis_src,
                &dis_dst,
                "sess",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert_eq!(r_dis_rdma.outcome, "cache_transfer_disabled");
        assert!(r_dis_rdma.terminal);

        let r_dis_relay = relay
            .transfer(
                &dis_src,
                &dis_dst,
                "sess",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert_eq!(r_dis_relay.outcome, "cache_transfer_disabled");
        assert!(r_dis_relay.terminal);

        dis1_task.abort();
        dis2_task.abort();

        // 3. cache_transfer.rdma=false with http=true -> non-terminal rdma_unsupported so Auto falls back to Relay.
        let (no_rdma_port, no_rdma_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let _ = req.into_body().collect().await;
            if path == "/props" {
                return props_response("v1", true, true, false);
            }
            if path == "/v1/cache/export" {
                return Response::builder()
                    .status(200)
                    .header("Content-Length", "4")
                    .body(Full::new(Bytes::from_static(b"DATA")))
                    .unwrap();
            }
            Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
        })
        .await;
        let (ok_dst_port, ok_dst_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let _ = req.into_body().collect().await;
            if path == "/props" {
                return props_response("v1", true, true, true);
            }
            if path == "/v1/cache/import" {
                return Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from_static(b"{\"status\":\"imported\"}")))
                    .unwrap();
            }
            Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
        })
        .await;

        let auto = AutoTransport::new(
            TransportMode::Auto,
            RdmaTransport::new(vec![link_s1_s2()], None, 5000),
            RelayTransport::new(None, 50_000_000),
        );
        let (auto_res, fell_back) = auto
            .transfer_with_meta(
                &backend_spec("S1", no_rdma_port, "studio1"),
                &backend_spec("S2", ok_dst_port, "studio2"),
                "sess",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(auto_res.ok);
        assert!(fell_back);
        assert_eq!(auto_res.transport, "relay");

        no_rdma_task.abort();
        ok_dst_task.abort();
    }

    #[tokio::test]
    async fn rdma_uses_cache_transfer_key_and_allows_loopback_without_keys() {
        let src_auth = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let src_auth_c = Arc::clone(&src_auth);
        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let auths = Arc::clone(&src_auth_c);
            async move {
                let path = req.uri().path().to_string();
                if path == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("v1", true, true, true);
                }
                auths.lock().unwrap().push(
                    req.headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .map(ToString::to_string),
                );
                let _ = req.into_body().collect().await;
                if path == "/v1/cache/rdma/offer" {
                    let body = json!({
                        "transfer_id": "tx-lb",
                        "server_version": "v1",
                        "byte_len": 1024,
                        "rdma_dev": "rdma_en2",
                        "qp_mode": "persistent",
                        "expires_ms": 20000
                    });
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                        .unwrap();
                }
                Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from_static(b"{}")))
                    .unwrap()
            }
        })
        .await;

        let (dst_port, dst_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let _ = req.into_body().collect().await;
            if path == "/props" {
                return props_response("v1", true, true, true);
            }
            Response::builder()
                .status(200)
                .body(Full::new(Bytes::from_static(
                    b"{\"status\":\"imported\",\"bytes\":1024}",
                )))
                .unwrap()
        })
        .await;

        let src = backend_spec("S1", src_port, "studio1");
        let dst = backend_spec("S2", dst_port, "studio2");
        let mut client_hdrs = HeaderMap::new();
        client_hdrs.insert("authorization", HeaderValue::from_static("Bearer client-tok"));

        // 1. With cache_transfer_key set: sends Bearer <transfer_key>, never client-tok.
        let rdma_keyed = RdmaTransport::new(vec![link_s1_s2()], None, 5000)
            .with_cache_transfer_key(Some("rdma-secret".to_string()));
        let r1 = rdma_keyed
            .transfer(
                &src,
                &dst,
                "s1",
                &client_hdrs,
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(r1.ok);
        assert_eq!(
            *src_auth.lock().unwrap(),
            vec![
                Some("Bearer rdma-secret".to_string()),
                Some("Bearer rdma-secret".to_string())
            ]
        );

        // 2. With both cache_transfer_key and internal unset: loopback mode (no Authorization header).
        src_auth.lock().unwrap().clear();
        let rdma_loopback = RdmaTransport::new(vec![link_s1_s2()], None, 5000);
        let r2 = rdma_loopback
            .transfer(
                &src,
                &dst,
                "s2",
                &client_hdrs,
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(r2.ok);
        assert_eq!(*src_auth.lock().unwrap(), vec![None, None]);

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn props_enforces_serving_api_key_and_never_sends_cache_transfer_key() {
        let props_auth_seen = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let props_auth_c = Arc::clone(&props_auth_seen);
        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let auths = Arc::clone(&props_auth_c);
            async move {
                let path = req.uri().path().to_string();
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    auths.lock().unwrap().push(auth.clone());
                    if auth.as_deref() != Some("Bearer serving-secret") {
                        return Response::builder()
                            .status(401)
                            .body(Full::new(Bytes::from_static(b"{\"error\":\"unauthorized\"}")))
                            .unwrap();
                    }
                    return props_response("v1", true, true, false);
                }
                assert_eq!(path, "/v1/cache/export");
                assert_eq!(auth.as_deref(), Some("Bearer ct-secret"));
                Response::builder()
                    .status(200)
                    .header("Content-Length", "4")
                    .body(Full::new(Bytes::from_static(b"BLOB")))
                    .unwrap()
            }
        })
        .await;

        let (dst_port, dst_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let auth = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(ToString::to_string);
            let _ = req.into_body().collect().await;
            if path == "/props" {
                if auth.as_deref() != Some("Bearer serving-secret") {
                    return Response::builder()
                        .status(401)
                        .body(Full::new(Bytes::from_static(b"{\"error\":\"unauthorized\"}")))
                        .unwrap();
                }
                return props_response("v1", true, true, false);
            }
            assert_eq!(path, "/v1/cache/import");
            assert_eq!(auth.as_deref(), Some("Bearer ct-secret"));
            Response::builder()
                .status(200)
                .body(Full::new(Bytes::from_static(b"{\"status\":\"imported\"}")))
                .unwrap()
        })
        .await;

        let src = backend_spec("S1", src_port, "studio1");
        let dst = backend_spec("S2", dst_port, "studio2");

        // 1. Missing serving api_key -> 401 on /props; cache_transfer_key must NEVER be sent to /props.
        let relay_no_api = RelayTransport::new(None, 50_000_000)
            .with_cache_transfer_key(Some("ct-secret".to_string()));
        let r1 = relay_no_api
            .transfer(
                &src,
                &dst,
                "s1",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!r1.ok);
        assert_eq!(r1.outcome, "auth_error");
        assert_eq!(*props_auth_seen.lock().unwrap(), vec![None]);

        // 2. With serving api_key -> /props gets Bearer serving-secret, /v1/cache/* gets Bearer ct-secret.
        props_auth_seen.lock().unwrap().clear();
        let relay_ok = RelayTransport::new(None, 50_000_000)
            .with_api_key(Some("serving-secret".to_string()))
            .with_cache_transfer_key(Some("ct-secret".to_string()));
        let r2 = relay_ok
            .transfer(
                &src,
                &dst,
                "s2",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(r2.ok, "expected ok with serving api_key, got {r2:?}");
        assert_eq!(
            *props_auth_seen.lock().unwrap(),
            vec![
                Some("Bearer serving-secret".to_string()),
                Some("Bearer serving-secret".to_string()),
            ]
        );

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn relay_loopback_never_leaks_client_auth_headers() {
        let src_hdrs = Arc::new(Mutex::new(Vec::<(Option<String>, Option<String>)>::new()));
        let dst_hdrs = Arc::new(Mutex::new(Vec::<(Option<String>, Option<String>)>::new()));

        let src_h = Arc::clone(&src_hdrs);
        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let hdrs = Arc::clone(&src_h);
            async move {
                let path = req.uri().path().to_string();
                if path == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("v1", true, true, false);
                }
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                let x_api = req
                    .headers()
                    .get("x-api-key")
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                hdrs.lock().unwrap().push((auth, x_api));
                let _ = req.into_body().collect().await;
                Response::builder()
                    .status(200)
                    .header("Content-Length", "4")
                    .body(Full::new(Bytes::from_static(b"DATA")))
                    .unwrap()
            }
        })
        .await;

        let dst_h = Arc::clone(&dst_hdrs);
        let (dst_port, dst_task) = spawn_mock_backend(move |req| {
            let hdrs = Arc::clone(&dst_h);
            async move {
                let path = req.uri().path().to_string();
                if path == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("v1", true, true, false);
                }
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                let x_api = req
                    .headers()
                    .get("x-api-key")
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                hdrs.lock().unwrap().push((auth, x_api));
                let _ = req.into_body().collect().await;
                Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from_static(b"{\"status\":\"imported\"}")))
                    .unwrap()
            }
        })
        .await;

        let relay = RelayTransport::new(None, 50_000_000); // cache_transfer_key is None
        let mut client_hdrs = HeaderMap::new();
        client_hdrs.insert("authorization", HeaderValue::from_static("Bearer client-tok"));
        client_hdrs.insert("x-api-key", HeaderValue::from_static("client-x-key"));

        let res = relay
            .transfer(
                &backend_spec("S1", src_port, "studio1"),
                &backend_spec("S2", dst_port, "studio2"),
                "sess-noleak",
                &client_hdrs,
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(res.ok);
        assert_eq!(*src_hdrs.lock().unwrap(), vec![(None, None)]);
        assert_eq!(*dst_hdrs.lock().unwrap(), vec![(None, None)]);

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn rdma_recognizes_rdma_distributed_active_and_never_leaks_internal_key() {
        let auth_seen = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let auth_c = Arc::clone(&auth_seen);
        let (src_port, src_task) = spawn_mock_backend(move |req| {
            let auths = Arc::clone(&auth_c);
            async move {
                let path = req.uri().path().to_string();
                if path == "/props" {
                    let _ = req.into_body().collect().await;
                    return props_response("v1", true, true, true);
                }
                auths.lock().unwrap().push(
                    req.headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .map(ToString::to_string),
                );
                let _ = req.into_body().collect().await;
                let err = json!({
                    "error": {
                        "reason": "rdma_distributed_active",
                        "message": "distributed cluster active"
                    }
                });
                Response::builder()
                    .status(503)
                    .body(Full::new(Bytes::from(serde_json::to_vec(&err).unwrap())))
                    .unwrap()
            }
        })
        .await;

        let (dst_port, dst_task) = spawn_mock_backend(|req| async move {
            let _ = req.into_body().collect().await;
            props_response("v1", true, true, true)
        })
        .await;

        // Even with internal_key configured, RDMA must NOT send internal_key to /v1/cache/rdma/*.
        let internal: Arc<dyn InternalApi> = Arc::new(MockInternal::ok("v1", true, "S1"));
        let rdma = RdmaTransport::new(vec![link_s1_s2()], Some(internal), 5000);
        let res = rdma
            .transfer(
                &backend_spec("S1", src_port, "studio1"),
                &backend_spec("S2", dst_port, "studio2"),
                "sess-dist",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!res.ok);
        assert!(res.terminal);
        assert_eq!(res.outcome, "rdma_distributed_active");
        assert_eq!(*auth_seen.lock().unwrap(), vec![None]);

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn https_backend_refused_without_plaintext_tcp_or_secrets() {
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits_c = Arc::clone(&hits);
        let (port, task) = spawn_mock_backend(move |req| {
            let h = Arc::clone(&hits_c);
            async move {
                h.fetch_add(1, Ordering::SeqCst);
                let _ = req.into_body().collect().await;
                props_response("v1", true, true, true)
            }
        })
        .await;

        let mut https_src = backend_spec("S1", port, "studio1");
        https_src.scheme = "https".to_string();
        let http_dst = backend_spec("S2", port, "studio2");

        let relay = RelayTransport::new(None, 50_000_000)
            .with_backend_api_key(Some("serving-secret".to_string()))
            .with_cache_transfer_key(Some("ct-secret".to_string()));
        let r_relay = relay
            .transfer(
                &https_src,
                &http_dst,
                "sess-https",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!r_relay.ok);
        assert_eq!(r_relay.outcome, "export_error");
        assert!(r_relay.message.contains("unsupported scheme"));

        let rdma = RdmaTransport::new(vec![link_s1_s2()], None, 5000)
            .with_backend_api_key(Some("serving-secret".to_string()))
            .with_cache_transfer_key(Some("ct-secret".to_string()));
        let r_rdma = rdma
            .transfer(
                &https_src,
                &http_dst,
                "sess-https",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!r_rdma.ok);
        assert_eq!(r_rdma.outcome, "offer_error");
        assert!(r_rdma.message.contains("unsupported scheme"));

        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "HTTPS backend must never receive a plaintext TCP connection or secret"
        );
        task.abort();
    }

    #[tokio::test]
    async fn props_uses_client_auth_headers_and_falls_back_from_null_version() {
        let (src_port, src_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let auth = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(ToString::to_string);
            let _ = req.into_body().collect().await;
            if path == "/props" {
                if auth.as_deref() != Some("Bearer client-backend-key") {
                    return Response::builder()
                        .status(401)
                        .body(Full::new(Bytes::from_static(b"{}")))
                        .unwrap();
                }
                let body = json!({
                    "server_version": Value::Null,
                    "settings": { "version": "v-fallback" },
                    "cache_transfer": { "enabled": true, "http": true, "rdma": false }
                });
                return Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                    .unwrap();
            }
            assert_eq!(path, "/v1/cache/export");
            assert_eq!(auth.as_deref(), Some("Bearer ct-secret"));
            Response::builder()
                .status(200)
                .header("Content-Length", "4")
                .body(Full::new(Bytes::from_static(b"BLOB")))
                .unwrap()
        })
        .await;

        let (dst_port, dst_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let auth = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(ToString::to_string);
            let _ = req.into_body().collect().await;
            if path == "/props" {
                if auth.as_deref() != Some("Bearer client-backend-key") {
                    return Response::builder()
                        .status(401)
                        .body(Full::new(Bytes::from_static(b"{}")))
                        .unwrap();
                }
                let body = json!({
                    "server_version": "",
                    "settings": { "version": "v-fallback" },
                    "cache_transfer": { "enabled": true, "http": true, "rdma": false }
                });
                return Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                    .unwrap();
            }
            assert_eq!(path, "/v1/cache/import");
            assert_eq!(auth.as_deref(), Some("Bearer ct-secret"));
            Response::builder()
                .status(200)
                .body(Full::new(Bytes::from_static(b"{\"status\":\"imported\"}")))
                .unwrap()
        })
        .await;

        let mut client_hdrs = HeaderMap::new();
        client_hdrs.insert(
            "authorization",
            HeaderValue::from_static("Bearer client-backend-key"),
        );
        let relay = RelayTransport::new(None, 50_000_000)
            .with_cache_transfer_key(Some("ct-secret".to_string()));
        let res = relay
            .transfer(
                &backend_spec("S1", src_port, "studio1"),
                &backend_spec("S2", dst_port, "studio2"),
                "sess-client-props",
                &client_hdrs,
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(res.ok, "expected client auth + null/empty version fallback to succeed, got {res:?}");

        src_task.abort();
        dst_task.abort();
    }

    #[tokio::test]
    async fn dst_props_connect_refused_marks_dst_failed() {
        let (src_port, src_task) = spawn_mock_backend(|req| async move {
            let _ = req.into_body().collect().await;
            props_response("v1", true, true, true)
        })
        .await;
        // Allocate and immediately drop a listener to guarantee a closed loopback port.
        let closed_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_port = closed_l.local_addr().unwrap().port();
        drop(closed_l);

        let failed = Arc::new(Mutex::new(Vec::<String>::new()));
        let failed_c = Arc::clone(&failed);
        let hook: BackendFailureHook = Arc::new(move |name, _reason| {
            failed_c.lock().unwrap().push(name.to_string());
        });

        let relay = RelayTransport::new(None, 50_000_000).with_failure_hook(Arc::clone(&hook));
        let res = relay
            .transfer(
                &backend_spec("S1", src_port, "studio1"),
                &backend_spec("S2", closed_port, "studio2"),
                "sess-dst-dead",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!res.ok);
        assert_eq!(res.outcome, "import_connect_error");
        assert_eq!(*failed.lock().unwrap(), vec!["S2".to_string()]);

        // When BOTH src and dst refuse connection, BOTH backends must be marked failed.
        failed.lock().unwrap().clear();
        let closed_l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_port2 = closed_l2.local_addr().unwrap().port();
        drop(closed_l2);
        let res_both = relay
            .transfer(
                &backend_spec("S1", closed_port2, "studio1"),
                &backend_spec("S2", closed_port, "studio2"),
                "sess-both-dead",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!res_both.ok);
        assert_eq!(
            *failed.lock().unwrap(),
            vec!["S1".to_string(), "S2".to_string()]
        );

        src_task.abort();
    }

    #[tokio::test]
    async fn configured_backend_api_key_overrides_router_auth_headers_on_props() {
        let (src_port, src_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let auth = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(ToString::to_string);
            let _ = req.into_body().collect().await;
            if path == "/props" {
                if auth.as_deref() != Some("Bearer backend-serving-key") {
                    return Response::builder()
                        .status(401)
                        .body(Full::new(Bytes::from_static(b"{}")))
                        .unwrap();
                }
                return props_response("v1", true, true, false);
            }
            Response::builder()
                .status(200)
                .header("Content-Length", "4")
                .body(Full::new(Bytes::from_static(b"BLOB")))
                .unwrap()
        })
        .await;

        let (dst_port, dst_task) = spawn_mock_backend(|req| async move {
            let path = req.uri().path().to_string();
            let auth = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(ToString::to_string);
            let _ = req.into_body().collect().await;
            if path == "/props" {
                if auth.as_deref() != Some("Bearer backend-serving-key") {
                    return Response::builder()
                        .status(401)
                        .body(Full::new(Bytes::from_static(b"{}")))
                        .unwrap();
                }
                return props_response("v1", true, true, false);
            }
            Response::builder()
                .status(200)
                .body(Full::new(Bytes::from_static(b"{\"status\":\"imported\"}")))
                .unwrap()
        })
        .await;

        let mut wrong_hdrs = HeaderMap::new();
        wrong_hdrs.insert(
            "authorization",
            HeaderValue::from_static("Bearer router-feed-key"),
        );
        let relay = RelayTransport::new(None, 50_000_000)
            .with_backend_api_key(Some("backend-serving-key".to_string()));
        let res = relay
            .transfer(
                &backend_spec("S1", src_port, "studio1"),
                &backend_spec("S2", dst_port, "studio2"),
                "sess-bg-move",
                &wrong_hdrs,
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(res.ok, "configured backend_api_key must win over router auth header: {res:?}");

        // Without any valid key, /props 401 must report auth_error, NOT mixed_build.
        let unauth_relay = RelayTransport::new(None, 50_000_000);
        let res_unauth = unauth_relay
            .transfer(
                &backend_spec("S1", src_port, "studio1"),
                &backend_spec("S2", dst_port, "studio2"),
                "sess-unauth",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!res_unauth.ok);
        assert_eq!(res_unauth.outcome, "auth_error", "401 on /props must report auth_error, not mixed_build: {res_unauth:?}");

        // Request auth header must win over fallback_api_key when backend_api_key is unset;
        // fallback_api_key is used only when request auth headers are absent.
        let mut client_hdrs = HeaderMap::new();
        client_hdrs.insert(
            "authorization",
            HeaderValue::from_static("Bearer backend-serving-key"),
        );
        let relay_client_wins = RelayTransport::new(None, 50_000_000)
            .with_fallback_api_key(Some("different-router-key".to_string()));
        let res_client = relay_client_wins
            .transfer(
                &backend_spec("S1", src_port, "studio1"),
                &backend_spec("S2", dst_port, "studio2"),
                "sess-client-wins",
                &client_hdrs,
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(res_client.ok, "client auth header must win over fallback_api_key: {res_client:?}");

        let relay_fallback = RelayTransport::new(None, 50_000_000)
            .with_fallback_api_key(Some("backend-serving-key".to_string()));
        let res_fb = relay_fallback
            .transfer(
                &backend_spec("S1", src_port, "studio1"),
                &backend_spec("S2", dst_port, "studio2"),
                "sess-fallback",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(res_fb.ok, "fallback_api_key must authenticate when request headers are empty: {res_fb:?}");

        src_task.abort();
        dst_task.abort();
    }
}
