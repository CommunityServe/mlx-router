//! Direct TB5 RDMA + Relay peer KV-cache transfer and single-flight dedup (owned by V2-U6).

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use http::{HeaderMap, Method, Request};
use http_body::Frame;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};

use crate::cluster::rdma_topology::RdmaTopologyStore;
use crate::types::{
    BackendSpec, CacheTransport, InternalApi, PeerFetchConfig, PeerFetchResult, RdmaLinkConfig,
    RdmaOffer, RdmaPullResult, TransportMode,
};
use crate::util::{
    http_raw_request, lock_unpoisoned, text_is_memory_refusal, HttpRawErr, HttpRawReq,
    MEMORY_REFUSAL_REASONS,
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

/// Maximum accepted length for `/props` identity digest fields (`pack_identity`, `settings_key`).
const MAX_IDENTITY_LEN: usize = 80;

/// Full peer identity retained across `offer -> pull` and `export -> import`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PeerIdentity {
    server_version: String,
    pack_identity: Option<String>,
    settings_key: Option<String>,
}

/// Compare two `PeerIdentity` tuples (both absent is permissive for legacy peers;
/// one-sided absent refuses as mismatch), returning the first mismatched field name.
fn compare_peer_identity(a: &PeerIdentity, b: &PeerIdentity) -> Result<(), &'static str> {
    if a.server_version != b.server_version {
        return Err("server_version");
    }
    if a.pack_identity != b.pack_identity {
        return Err("pack_identity");
    }
    if a.settings_key != b.settings_key {
        return Err("settings_key");
    }
    Ok(())
}

/// Capabilities and identity parsed from `GET /props`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropsCapabilities {
    pub server_version: String,
    pub pack_identity: Option<String>,
    pub settings_key: Option<String>,
    pub enabled: bool,
    pub http: bool,
    pub rdma: bool,
}

impl PropsCapabilities {
    fn identity(&self) -> PeerIdentity {
        PeerIdentity {
            server_version: self.server_version.clone(),
            pack_identity: self.pack_identity.clone(),
            settings_key: self.settings_key.clone(),
        }
    }
}

fn parse_optional_identity_field(
    obj: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, ()> {
    let Some(val) = obj.get(key) else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let Some(s) = val.as_str() else {
        return Err(());
    };
    if s.is_empty()
        || s.trim() != s
        || !crate::solver::signature::is_clean_printable_ascii(s, MAX_IDENTITY_LEN)
    {
        return Err(());
    }
    Ok(Some(s.to_string()))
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

/// Parses `GET /props` JSON for `server_version` (or `settings.version`), optional
/// `pack_identity` / `settings_key`, and `cache_transfer.{enabled, http, rdma}`.
pub fn parse_props_report(val: &Value) -> Option<PropsCapabilities> {
    let obj = val.as_object()?;
    let server_version = extract_props_version(val, true)?;
    let pack_identity = parse_optional_identity_field(obj, "pack_identity").ok()?;
    let settings_key = parse_optional_identity_field(obj, "settings_key").ok()?;

    let ct = obj.get("cache_transfer")?.as_object()?;
    let enabled = ct.get("enabled")?.as_bool()?;
    let http = ct.get("http").and_then(|v| v.as_bool()).unwrap_or(enabled);
    let rdma = ct.get("rdma").and_then(|v| v.as_bool()).unwrap_or(false);

    Some(PropsCapabilities {
        server_version,
        pack_identity,
        settings_key,
        enabled,
        http,
        rdma,
    })
}

fn raw_version_label(val: Option<&Value>) -> String {
    val.and_then(|v| extract_props_version(v, false))
        .unwrap_or_else(|| "unknown".to_string())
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
                    let text_of = |field: &str| {
                        eobj.get(field)
                            .filter(|v| !v.is_null())
                            .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_string))
                            .filter(|s| !s.is_empty())
                    };
                    let (reason, detail) = (text_of("reason"), text_of("message"));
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
    status == 409
        && match reason {
            Some(r) => matches!(r, "duplicate" | "stale_or_duplicate" | "stale_duplicate"),
            None => {
                let lower = message.to_ascii_lowercase();
                lower.contains("stale or duplicate") || lower.trim() == "duplicate"
            }
        }
}

fn extract_props_auth_header(
    auth_headers: &HeaderMap,
    configured_backend_key: Option<&str>,
) -> Option<(&'static str, String)> {
    if let Some(k) = configured_backend_key
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(("Authorization", format!("Bearer {k}")));
    }
    [("authorization", "Authorization"), ("x-api-key", "X-Api-Key")]
        .into_iter()
        .find_map(|(hdr_name, canonical)| {
            let val = auth_headers.get(hdr_name)?.to_str().ok()?.trim();
            (!val.is_empty()).then(|| (canonical, val.to_string()))
        })
}

/// A terminal failure with no timings or bytes.
fn failure(
    transport: &str,
    stage: &str,
    outcome: impl Into<String>,
    message: impl Into<String>,
) -> PeerFetchResult {
    PeerFetchResult {
        ok: false,
        transport: transport.to_string(),
        stage: Some(stage.to_string()),
        outcome: outcome.into(),
        message: message.into(),
        bytes: 0,
        offer_ms: None,
        transfer_ms: None,
        attach_ms: None,
        total_ms: 0.0,
        terminal: true,
        memory_refused: false,
        duplicate: false,
    }
}

/// One step of a transfer; `Err` is the finished (boxed) result of the whole attempt.
type Step<T> = Result<T, Box<PeerFetchResult>>;

/// Endpoints, timings and byte count shared by every result of one transfer attempt.
#[derive(Clone, Copy)]
struct FetchCtx<'a> {
    transport: &'static str,
    src: &'a BackendSpec,
    dst: &'a BackendSpec,
    hook: Option<&'a BackendFailureHook>,
    deadline: tokio::time::Instant,
    t0: Instant,
    offer_ms: Option<f64>,
    relay_ms: Option<f64>,
    attach_ms: Option<f64>,
    bytes: u64,
}

impl<'a> FetchCtx<'a> {
    fn new(
        transport: &'static str,
        src: &'a BackendSpec,
        dst: &'a BackendSpec,
        hook: Option<&'a BackendFailureHook>,
        deadline: tokio::time::Instant,
    ) -> Self {
        Self {
            transport,
            src,
            dst,
            hook,
            deadline,
            t0: Instant::now(),
            offer_ms: None,
            relay_ms: None,
            attach_ms: None,
            bytes: 0,
        }
    }

    /// A terminal failure: no other transport may retry.
    fn err(
        &self,
        stage: &str,
        outcome: impl Into<String>,
        message: impl Into<String>,
    ) -> Box<PeerFetchResult> {
        Box::new(PeerFetchResult {
            bytes: self.bytes,
            offer_ms: self.offer_ms,
            transfer_ms: self.relay_ms,
            attach_ms: self.attach_ms,
            total_ms: elapsed_ms(self.t0),
            ..failure(self.transport, stage, outcome, message)
        })
    }

    /// A non-terminal failure: `Auto` mode may fall back to relay.
    fn err_fallback(
        &self,
        stage: &str,
        outcome: impl Into<String>,
        message: impl Into<String>,
    ) -> Box<PeerFetchResult> {
        let mut res = self.err(stage, outcome, message);
        res.terminal = false;
        res
    }

    fn ok(&self) -> PeerFetchResult {
        PeerFetchResult {
            ok: true,
            stage: None,
            terminal: false,
            ..*self.err("", "imported", "")
        }
    }

    /// Until the first leg answers, `offer_ms` is the time spent so far.
    fn timed(mut self) -> Self {
        self.offer_ms = self.offer_ms.or_else(|| Some(elapsed_ms(self.t0)));
        self
    }

    /// Time left before the deadline, or a `<stage>_timeout` failure.
    fn remaining(&self, stage: &str) -> Step<Duration> {
        let now = tokio::time::Instant::now();
        if now >= self.deadline {
            let outcome = format!("{stage}_timeout");
            return Err(self.timed().err(stage, outcome, "fetch deadline exceeded"));
        }
        Ok(self.deadline.saturating_duration_since(now))
    }

    fn mark_failed(&self, backend: &BackendSpec, reason: &str) {
        if let Some(cb) = self.hook {
            cb(&backend.name, reason);
        }
    }
}

/// One request of a transfer. Each passes a fresh `/props` gate first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Leg {
    Offer,
    Pull,
    Export,
    Import,
}

impl Leg {
    fn name(self) -> &'static str {
        match self {
            Leg::Offer => "offer",
            Leg::Pull => "pull",
            Leg::Export => "export",
            Leg::Import => "import",
        }
    }

    fn is_rdma(self) -> bool {
        matches!(self, Leg::Offer | Leg::Pull)
    }
}

/// Turn a refused transfer leg into its result. The first matching rule wins: a memory
/// refusal can arrive on any status, and an identity 409 may mention "duplicate".
fn refused_leg(ctx: &FetchCtx<'_>, leg: Leg, status: u16, body: &[u8]) -> Box<PeerFetchResult> {
    let name = leg.name();
    let (reason, msg) = extract_error_reason_and_message(body);
    let reason = reason.as_deref();
    let by_status = format!("{name}_{status}");
    let relay_may_work =
        leg.is_rdma() && matches!(status, 404 | 501 | 503) && reason != Some("cache_miss");

    if is_memory_refusal_response(status, reason, &msg, body) {
        let outcome = match (leg, reason) {
            (Leg::Pull, Some("import_no_room")) => "import_no_room".to_string(),
            _ => by_status,
        };
        let mut res = ctx.err(name, outcome, msg);
        res.memory_refused = true;
        res.terminal = leg != Leg::Offer || !relay_may_work;
        return res;
    }
    if let Some(res) = rdma_active_error(ctx, name, reason, &msg) {
        return res;
    }
    match (status, reason) {
        (409, Some("mixed_build" | "version_mismatch")) => {
            return ctx.err(name, "mixed_build", msg);
        }
        (409, Some("identity_pending")) => {
            return ctx.err(name, format!("{name}_identity_pending"), msg);
        }
        (409, Some("qp_reset")) if leg == Leg::Pull => {
            return ctx.err_fallback(name, "qp_reset", msg);
        }
        (404, Some("cache_miss")) if leg == Leg::Offer => {
            return ctx.err(name, "cache_miss", msg);
        }
        _ => {}
    }
    // Only `dst` can say it already holds the entry.
    let duplicate =
        matches!(leg, Leg::Pull | Leg::Import) && is_duplicate_409(status, reason, &msg);
    let mut res = ctx.err(name, by_status, msg);
    res.duplicate = duplicate;
    res.terminal = !relay_may_work;
    res
}

/// Names a `/props` failure that says nothing about the peer's build, so it is worth a retry.
fn transient_props_outcome(res: &Result<(u16, Vec<u8>), HttpCallErr>) -> Option<String> {
    match res {
        Ok((status @ 500..=599, _)) => Some(format!("props_http_{status}")),
        Err(HttpCallErr::Timeout) => Some("props_timeout".to_string()),
        Err(HttpCallErr::Io(_)) => Some("props_io_error".to_string()),
        _ => None,
    }
}

/// Before `leg`, poll both `/props` and require one shared `PeerIdentity` (equal to `expected` when set).
async fn gate_props(
    ctx: &FetchCtx<'_>,
    leg: Leg,
    auth_headers: &HeaderMap,
    backend_api_key: Option<&str>,
    expected: Option<&PeerIdentity>,
) -> Step<(PropsCapabilities, PropsCapabilities)> {
    let (stage, dst_leg) = match leg {
        Leg::Offer => ("export", "pull"),
        Leg::Pull => ("import", "pull"),
        Leg::Export => ("export", "import"),
        Leg::Import => ("import", "import"),
    };
    let (src, dst) = (ctx.src, ctx.dst);
    if let Some(bad) = [src, dst].into_iter().find(|b| b.scheme != "http") {
        let msg = format!("unsupported scheme: {}", bad.scheme);
        let name = leg.name();
        return Err(ctx.timed().err(name, format!("{name}_error"), msg));
    }
    let probe_timeout = BUILD_PROBE_TIMEOUT.min(ctx.remaining(stage)?);
    let auth_owned = extract_props_auth_header(auth_headers, backend_api_key);
    let auth = auth_owned.as_ref().map(|(k, v)| (*k, v.as_str()));
    let (src_res, dst_res) = tokio::join!(
        send_json_http_raw(src, Method::GET, "/props", None, auth, probe_timeout),
        send_json_http_raw(dst, Method::GET, "/props", None, auth, probe_timeout),
    );

    let refused = |backend: &BackendSpec, res: &Result<_, HttpCallErr>| match res {
        Err(HttpCallErr::Connect(e)) => {
            ctx.mark_failed(backend, &format!("connect: {e}"));
            true
        }
        _ => false,
    };
    let (src_dead, dst_dead) = (refused(src, &src_res), refused(dst, &dst_res));
    if src_dead || dst_dead {
        let dead = if src_dead { "export" } else { dst_leg };
        return Err(ctx.timed().err(dead, format!("{dead}_connect_error"), ""));
    }
    let timed_out = [&src_res, &dst_res]
        .iter()
        .any(|r| matches!(r, Err(HttpCallErr::Timeout)));
    if timed_out
        && (tokio::time::Instant::now() >= ctx.deadline || probe_timeout < BUILD_PROBE_TIMEOUT)
    {
        let outcome = format!("{stage}_timeout");
        return Err(ctx.timed().err(stage, outcome, "fetch deadline exceeded"));
    }
    let transient = [(src, &src_res), (dst, &dst_res)]
        .into_iter()
        .find_map(|(backend, res)| Some((backend, transient_props_outcome(res)?)));

    let reply = |res: Result<(u16, Vec<u8>), HttpCallErr>| {
        res.map_or((0, None), |(status, bytes)| {
            (status, serde_json::from_slice::<Value>(&bytes).ok())
        })
    };
    let (src_status, src_val) = reply(src_res);
    let (dst_status, dst_val) = reply(dst_res);
    let either = |codes: [u16; 2]| codes.contains(&src_status) || codes.contains(&dst_status);

    if either([404, 501]) {
        let msg = "props endpoint unsupported";
        return Err(match leg {
            Leg::Offer => ctx.err_fallback("offer", "rdma_unsupported", msg),
            Leg::Pull => ctx.err(stage, "mixed_build", msg),
            Leg::Export => {
                let msg = format!("mixed build: {} unknown, {} unknown", src.name, dst.name);
                ctx.err(stage, "mixed_build", msg)
            }
            Leg::Import => ctx.err(stage, "mixed_build", "props poll failed before import"),
        });
    }
    if either([401, 403]) {
        let msg = format!(
            "/props auth rejected ({}: {}, {}: {})",
            src.name, src_status, dst.name, dst_status
        );
        return Err(ctx.err(stage, "auth_error", msg));
    }
    if let Some((backend, outcome)) = transient {
        let msg = format!("/props poll failed on {}", backend.name);
        return Err(ctx.timed().err(stage, outcome, msg));
    }

    let parse = |status: u16, val: Option<Value>| {
        let caps = (status == 200)
            .then(|| val.as_ref().and_then(parse_props_report))
            .flatten();
        let label = caps
            .as_ref()
            .map(|c| c.server_version.clone())
            .unwrap_or_else(|| raw_version_label(val.as_ref()));
        (caps, label)
    };
    let (src_caps, src_label) = parse(src_status, src_val);
    let (dst_caps, dst_label) = parse(dst_status, dst_val);
    let mixed = |suffix: &str| {
        let msg = format!(
            "mixed build: {} {src_label}, {} {dst_label}{suffix}",
            src.name, dst.name
        );
        Err(ctx.err(stage, "mixed_build", msg))
    };

    let (Some(src_caps), Some(dst_caps)) = (src_caps, dst_caps) else {
        return mixed(" (failed or invalid /props poll)");
    };
    let src_id = src_caps.identity();
    let dst_id = dst_caps.identity();
    if let Err(field) = compare_peer_identity(&src_id, &dst_id) {
        return if field == "server_version" {
            mixed("")
        } else {
            mixed(&format!(" ({field} mismatch)"))
        };
    }
    if let Some(exp) = expected {
        if let Err(field) = compare_peer_identity(&src_id, exp) {
            return if field == "server_version" {
                mixed(&format!(" (both were {} at export)", exp.server_version))
            } else {
                mixed(&format!(" ({field} changed since export)"))
            };
        }
    }
    Ok((src_caps, dst_caps))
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
    /// `None` once a DELETE has completed or been handed to the detached fallback.
    pin: Option<PinLease>,
}

struct PinLease {
    src: BackendSpec,
    transfer_id: String,
    bearer_key: Option<String>,
    /// Keeps the backend counted as busy until the pin is gone.
    _inflight_hold: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

impl PinLease {
    async fn release(&self, how: PinRelease) {
        send_rdma_unpin(&self.src, &self.transfer_id, self.bearer_key.as_deref(), how).await;
    }
}

/// What `src` may do with the pinned cache once the offer is deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PinRelease {
    /// `?clean=1`: no DMA can be running, so the memory is reusable at once.
    Clean,
    /// `?clean=0`: the destination may still be reading it.
    Quarantine,
}

impl OfferPinGuard {
    fn new(
        src: BackendSpec,
        transfer_id: String,
        bearer_key: Option<String>,
        inflight_hold: Option<Arc<dyn std::any::Any + Send + Sync>>,
    ) -> Self {
        Self {
            pin: Some(PinLease {
                src,
                transfer_id,
                bearer_key,
                _inflight_hold: inflight_hold,
            }),
        }
    }

    async fn unpin(&mut self, how: PinRelease) {
        let Some(pin) = self.pin.as_ref() else {
            return;
        };
        pin.release(how).await;
        // Cleared ONLY after the DELETE attempt completes, so cancellation mid-unpin still
        // triggers the detached ?clean=0 Drop fallback with the inflight hold.
        self.pin = None;
    }

    /// Unpin, then stamp the failure with a total that includes the DELETE.
    async fn fail(
        &mut self,
        how: PinRelease,
        mut res: Box<PeerFetchResult>,
        t0: Instant,
    ) -> Box<PeerFetchResult> {
        self.unpin(how).await;
        res.total_ms = elapsed_ms(t0);
        res
    }
}

impl Drop for OfferPinGuard {
    fn drop(&mut self) {
        let Some(pin) = self.pin.take() else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // The method call makes the block own all of `pin`, inflight hold included.
            handle.spawn(async move { pin.release(PinRelease::Quarantine).await });
        }
    }
}

/// `Clean` only for statuses `dst` returns before any DMA starts.
fn release_after_pull_status(status: u16) -> PinRelease {
    match status {
        400 | 404 | 409 | 422 | 501 | 503 | 507 => PinRelease::Clean,
        _ => PinRelease::Quarantine,
    }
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
    how: PinRelease,
) {
    let path = format!(
        "/v1/cache/rdma/offer/{}?clean={}",
        encode_path_segment(transfer_id),
        u8::from(how == PinRelease::Clean)
    );
    let _ = post_json_http(src, Method::DELETE, &path, None, bearer_key, UNPIN_TIMEOUT).await;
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
    method: Method,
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
    method: Method,
    path: &str,
    body: Option<&Value>,
    auth_header: Option<(&'static str, &str)>,
    timeout: Duration,
) -> Result<(u16, Vec<u8>), HttpCallErr> {
    if backend.scheme != "http" {
        return Err(HttpCallErr::UnsupportedScheme(backend.scheme.clone()));
    }
    let addr = backend.addr();
    let payload = match body {
        Some(v) => serde_json::to_vec(v).map_err(|e| HttpCallErr::Io(e.to_string()))?,
        None => Vec::new(),
    };
    let mut headers: Vec<(&str, &str)> = auth_header.into_iter().collect();
    if body.is_some() {
        headers.push(("Content-Type", "application/json"));
    }
    let req = HttpRawReq {
        method,
        path,
        host_hdr: &addr,
        headers: &headers,
        body: payload.into(),
        max_body_bytes: 4 * 1024 * 1024,
        timeout,
        connect_timeout: Some(CONNECT_TIMEOUT),
        nodelay: false,
        tls: None,
    };
    match http_raw_request(&addr, &req).await {
        Ok(resp) => Ok((resp.status, resp.body.to_vec())),
        Err(HttpRawErr::Connect(e)) => Err(HttpCallErr::Connect(e)),
        Err(HttpRawErr::ConnectTimeout) => Err(HttpCallErr::Connect("timed out".to_string())),
        Err(HttpRawErr::Timeout) => Err(HttpCallErr::Timeout),
        Err(
            HttpRawErr::Tls(e)
            | HttpRawErr::Handshake(e)
            | HttpRawErr::Build(e)
            | HttpRawErr::Send(e)
            | HttpRawErr::Body(e),
        ) => Err(HttpCallErr::Io(e)),
    }
}

/// Result for a control-plane call that produced no status. `pull` reports a refused connect
/// as `pull_error`.
fn map_http_err(
    ctx: &FetchCtx<'_>,
    stage: &str,
    backend: &BackendSpec,
    err: HttpCallErr,
) -> Box<PeerFetchResult> {
    let pull = stage == "pull";
    let (kind, message) = match err {
        HttpCallErr::Connect(e) => {
            ctx.mark_failed(backend, &format!("connect: {e}"));
            if pull {
                ("error", "pull connect error".to_string())
            } else {
                ("connect_error", String::new())
            }
        }
        HttpCallErr::Timeout => ("timeout", format!("{stage} deadline exceeded")),
        HttpCallErr::UnsupportedScheme(s) => ("error", format!("unsupported scheme: {s}")),
        HttpCallErr::Io(_) if pull => ("error", "pull transport error".to_string()),
        HttpCallErr::Io(e) => ("error", e),
    };
    ctx.err(stage, format!("{stage}_{kind}"), message)
}

fn rdma_active_error(
    ctx: &FetchCtx<'_>,
    stage: &str,
    reason: Option<&str>,
    msg: &str,
) -> Option<Box<PeerFetchResult>> {
    let active = reason
        .filter(|r| matches!(*r, "rdma_tp4_active" | "rdma_distributed_active"))?;
    Some(ctx.err(stage, active, msg))
}

/// `POST /v1/cache/rdma/accept` on `backend`, returning the parsed 200 body.
async fn post_accept(
    ctx: &FetchCtx<'_>,
    backend: &BackendSpec,
    body: Value,
    bearer_key: Option<&str>,
    qp_reset_falls_back: bool,
) -> Step<Value> {
    let rem = ctx.remaining("accept")?;
    let path = "/v1/cache/rdma/accept";
    let (status, bytes) =
        post_json_http(backend, Method::POST, path, Some(&body), bearer_key, rem)
            .await
            .map_err(|e| map_http_err(ctx, "accept", backend, e))?;
    if status != 200 {
        let (reason, msg) = extract_error_reason_and_message(&bytes);
        let reason = reason.as_deref();
        let fallback = matches!(status, 404 | 501 | 503)
            || (qp_reset_falls_back && status == 409 && reason == Some("qp_reset"));
        return Err(rdma_active_error(ctx, "accept", reason, &msg).unwrap_or_else(|| {
            let outcome = match (status, reason) {
                (409, Some("mixed_build" | "version_mismatch")) => "mixed_build".to_string(),
                (409, Some("identity_pending")) => "accept_identity_pending".to_string(),
                _ => format!("accept_{status}"),
            };
            let mut res = ctx.err("accept", outcome, msg);
            res.terminal = !fallback;
            res
        }));
    }
    serde_json::from_slice(&bytes)
        .map_err(|e| ctx.err("accept", "accept_bad_json", e.to_string()))
}

/// `(gid, qpn, psn)` from an `/accept` reply whose `status` must be `want`.
fn parse_accept_reply(
    val: &Value,
    want: &str,
    endpoint: &str,
    label: &str,
) -> Result<(String, u32, u32), String> {
    let status = val.get("status");
    if status.and_then(Value::as_str) != Some(want) {
        return Err(format!("{endpoint} returned non-{want} status {status:?}"));
    }
    let as_u32 = |v: &Value| v.as_u64().and_then(|n| u32::try_from(n).ok());
    let (Some(gid), Some(qpn)) = (
        val.get("gid")
            .and_then(Value::as_str)
            .filter(|g| !g.is_empty()),
        val.get("qpn").and_then(as_u32),
    ) else {
        return Err(format!("missing or invalid {label} gid/qpn"));
    };
    let psn = match val.get("psn") {
        None | Some(Value::Null) => 7,
        Some(v) => as_u32(v).ok_or_else(|| format!("invalid {label} psn"))?,
    };
    Ok((gid.to_string(), qpn, psn))
}

/// The source's freshly built sender QP, waiting for a peer.
struct SenderQp {
    gid: String,
    qpn: u32,
    psn: Option<u32>,
}

/// What the offer asks the router to do before the pull.
enum QpMode {
    /// The link's QP pair is already connected.
    Persistent,
    Accept(SenderQp),
}

impl QpMode {
    /// `Err` when the offer asks for a handshake without naming its sender QP.
    fn of(offer: &RdmaOffer) -> Result<Self, &'static str> {
        if offer.qp_mode.as_deref() != Some("accept") {
            return Ok(QpMode::Persistent);
        }
        let gid = offer.gid.clone().filter(|g| !g.is_empty());
        let (Some(gid), Some(qpn)) = (gid, offer.qpn) else {
            return Err("missing src gid/qpn in offer");
        };
        Ok(QpMode::Accept(SenderQp {
            gid,
            qpn,
            psn: offer.psn,
        }))
    }
}

/// Router-mediated UC QP INIT -> RTR -> RTS handshake for a freshly offered sender QP.
async fn handshake_qp_pair(
    ctx: &FetchCtx<'_>,
    src_dev: &str,
    dst_dev: &str,
    transfer_id: &str,
    sender: &SenderQp,
    bearer_key: Option<&str>,
) -> Step<()> {
    let bad_json = |msg: String| ctx.err("accept", "accept_bad_json", msg);
    let offer_qpn = sender.qpn;

    // Always reset=true: gid/qpn are known, so dst builds a fresh .recv QP (no stale PSN reuse
    // on a QPN collision, no .send/.recv role ambiguity).
    let dst_body = json!({
        "peer_id": ctx.src.box_name,
        "rdma_dev": dst_dev,
        "peer_gid": sender.gid,
        "peer_qpn": offer_qpn,
        "peer_psn": sender.psn,
        "reset": true,
    });
    let dst_val = post_accept(ctx, ctx.dst, dst_body, bearer_key, false).await?;
    let (dst_gid, dst_qpn, dst_psn) =
        parse_accept_reply(&dst_val, "ready", "dst:/accept", "dst").map_err(bad_json)?;

    let src_body = json!({
        "transfer_id": transfer_id,
        "peer_id": ctx.dst.box_name,
        "rdma_dev": src_dev,
        "peer_gid": dst_gid,
        "peer_qpn": dst_qpn,
        "peer_psn": dst_psn,
    });
    let src_val = post_accept(ctx, ctx.src, src_body, bearer_key, true).await?;

    // Verify src transitioned the exact offered sender QP to ready (never silently proceed if
    // src quiesced/restarted and created a mismatched QP).
    let src_ready = src_val.get("status").and_then(Value::as_str) == Some("ready");
    let src_qpn_matches = src_val.get("qpn").and_then(Value::as_u64) == Some(u64::from(offer_qpn));
    let src_psn_matches = sender.psn.is_none_or(|expected| {
        src_val
            .get("psn")
            .and_then(Value::as_u64)
            .is_some_and(|p| (p as u32 & 0x00ff_ffff) == (expected & 0x00ff_ffff))
    });
    if !src_ready || !src_qpn_matches || !src_psn_matches {
        let msg = format!(
            "src:/accept returned status={:?} qpn={:?} psn={:?}, expected ready qpn={offer_qpn} psn={:?}",
            src_val.get("status"),
            src_val.get("qpn"),
            src_val.get("psn"),
            sender.psn
        );
        return Err(ctx.err_fallback("accept", "accept_qp_mismatch", msg));
    }
    Ok(())
}

/// Caller must hold `qp_lock(src.box_name, dst.box_name)` across this call and any cleanup
/// unpin on failure so a queued waiter on the same link does not hit `rdma_busy`.
async fn reset_and_handshake_qp(
    ctx: &FetchCtx<'_>,
    src_dev: &str,
    dst_dev: &str,
    offer: &mut RdmaOffer,
    bearer_key: Option<&str>,
) -> Step<()> {
    let reset_body = json!({
        "peer_id": ctx.dst.box_name,
        "rdma_dev": src_dev,
        "reset": true,
    });
    let val = post_accept(ctx, ctx.src, reset_body, bearer_key, false).await?;
    let (gid, qpn, psn) = parse_accept_reply(&val, "init", "src:/accept(reset)", "reset")
        .map_err(|msg| ctx.err("accept", "accept_bad_json", msg))?;
    let sender = SenderQp {
        gid,
        qpn,
        psn: Some(psn),
    };
    // The pull carries the rebuilt QP back to `dst` inside `offer`.
    offer.gid = Some(sender.gid.clone());
    offer.qpn = Some(qpn);
    offer.psn = sender.psn;
    offer.qp_mode = Some("accept".to_string());
    handshake_qp_pair(ctx, src_dev, dst_dev, &offer.transfer_id, &sender, bearer_key).await
}

/// One `POST dst:/v1/cache/rdma/pull`. On `Err` the pin is already released: clean when nothing
/// was sent, quarantined when the request left and DMA may be running.
async fn pull_once(
    ctx: &FetchCtx<'_>,
    pin_guard: &mut OfferPinGuard,
    offer: &RdmaOffer,
    session_key: &str,
    dst_dev: &str,
    bearer_key: Option<&str>,
) -> Step<(u16, Vec<u8>)> {
    let rem = match ctx.remaining("pull") {
        Ok(rem) => rem,
        Err(res) => return Err(pin_guard.fail(PinRelease::Clean, res, ctx.t0).await),
    };
    let pull_body = json!({
        "transfer_id": offer.transfer_id,
        "session_key": session_key,
        "peer_id": ctx.src.box_name,
        "rdma_dev": dst_dev,
        "deadline_ms": (rem.as_millis() as u64).max(1),
        "offer": offer,
    });
    let path = "/v1/cache/rdma/pull";
    match post_json_http(ctx.dst, Method::POST, path, Some(&pull_body), bearer_key, rem).await {
        Ok(reply) => Ok(reply),
        Err(e) => {
            let release = match e {
                HttpCallErr::UnsupportedScheme(_) => PinRelease::Clean,
                _ => PinRelease::Quarantine,
            };
            let res = map_http_err(ctx, "pull", ctx.dst, e);
            Err(pin_guard.fail(release, res, ctx.t0).await)
        }
    }
}

fn is_qp_reset_reply(status: u16, body: &[u8]) -> bool {
    status == 409 && extract_error_reason_and_message(body).0.as_deref() == Some("qp_reset")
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
    rdma_topology: Arc<RdmaTopologyStore>,
    api_key: Option<String>,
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
        Self::with_topology(
            Arc::new(RdmaTopologyStore::new(rdma_links)),
            internal,
            offer_grace_ms,
        )
    }

    pub fn with_topology(
        rdma_topology: Arc<RdmaTopologyStore>,
        _internal: Option<Arc<dyn InternalApi>>,
        offer_grace_ms: u64,
    ) -> Self {
        Self {
            rdma_topology,
            api_key: None,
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

    fn qp_lock(&self, src_box: &str, dst_box: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = lock_unpoisoned(&self.qp_locks);
        Arc::clone(
            map.entry((src_box.to_string(), dst_box.to_string()))
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Offer (src) -> accept handshake if the QP is cold -> pull (dst) -> unpin (src).
    async fn run(
        &self,
        ctx: &mut FetchCtx<'_>,
        session_key: &str,
        auth_headers: &HeaderMap,
    ) -> Step<PeerFetchResult> {
        let (src, dst) = (ctx.src, ctx.dst);
        let links = self.rdma_topology.links();
        let Some((src_dev, _, dst_dev, _)) =
            RdmaLinkConfig::match_all_for_pair(&links, &src.box_name, &dst.box_name)
                .into_iter()
                .next()
        else {
            let msg = format!("no rdma_links entry for {} -> {}", src.box_name, dst.box_name);
            return Err(ctx.err_fallback("offer", "rdma_no_link", msg));
        };
        let bearer_key = self.cache_transfer_key.as_deref();
        let api_key = self.api_key.as_deref();

        // Fresh server_version + cache_transfer gate before Step 1 (Offer).
        let (src_caps, dst_caps) =
            gate_props(ctx, Leg::Offer, auth_headers, api_key, None).await?;
        if !src_caps.enabled || !dst_caps.enabled {
            let msg = "cache_transfer.enabled=false on endpoint";
            return Err(ctx.err("offer", "cache_transfer_disabled", msg));
        }
        if !src_caps.rdma || !dst_caps.rdma {
            let msg = "cache_transfer.rdma=false on endpoint";
            return Err(ctx.err_fallback("offer", "rdma_unsupported", msg));
        }
        let expected_id = src_caps.identity();

        ctx.remaining("offer")?;
        // Serialize cold (offer + accept) per directed (src_box, dst_box) pair so two concurrent
        // cold transfers cannot interleave INIT QP handshakes. Released right after accept (or
        // immediately on warm persistent offers) before Step 2 pull.
        let link_lock = self.qp_lock(&src.box_name, &dst.box_name);
        let link_guard = tokio::time::timeout_at(ctx.deadline, link_lock.lock())
            .await
            .map_err(|_| {
                let msg = "fetch deadline exceeded waiting for QP lock";
                ctx.timed().err("offer", "offer_timeout", msg)
            })?;
        let rem = ctx.remaining("offer")?;
        let offer_body = json!({
            "session_key": session_key,
            "peer_id": dst.box_name,
            "rdma_dev": src_dev,
            "expires_ms": (rem.as_millis() as u64).max(1).saturating_add(self.offer_grace_ms),
        });
        let path = "/v1/cache/rdma/offer";
        let offer_resp =
            post_json_http(src, Method::POST, path, Some(&offer_body), bearer_key, rem).await;
        ctx.offer_ms = Some(elapsed_ms(ctx.t0));
        let (status, bytes) = offer_resp.map_err(|e| map_http_err(ctx, "offer", src, e))?;

        if status == 204 {
            return Err(ctx.err("offer", "cache_miss", "session not cached on source"));
        }
        if status != 200 {
            return Err(refused_leg(ctx, Leg::Offer, status, &bytes));
        }
        let mut offer: RdmaOffer = serde_json::from_slice(&bytes)
            .map_err(|e| ctx.err("offer", "offer_bad_json", e.to_string()))?;

        // Hold OfferPinGuard immediately once Step 1 succeeds, retaining any coordinator inflight token.
        let mut pin_guard = OfferPinGuard::new(
            src.clone(),
            offer.transfer_id.clone(),
            self.cache_transfer_key.clone(),
            INFLIGHT_HOLD.try_with(Arc::clone).ok(),
        );

        if offer.server_version != expected_id.server_version {
            let msg = format!(
                "offer server_version {} != expected {}",
                offer.server_version, expected_id.server_version
            );
            let res = ctx.err("offer", "mixed_build", msg);
            return Err(pin_guard.fail(PinRelease::Clean, res, ctx.t0).await);
        }

        // Fresh (server_version, pack_identity, settings_key) gate before Step 2 (Pull).
        let pull_gate = gate_props(
            ctx,
            Leg::Pull,
            auth_headers,
            api_key,
            Some(&expected_id),
        );
        if let Err(res) = pull_gate.await {
            return Err(pin_guard.fail(PinRelease::Clean, res, ctx.t0).await);
        }

        // Step 1.5 (cold QP only): handshake via /v1/cache/rdma/accept.
        let mut did_cold_handshake = false;
        let handshake = match QpMode::of(&offer) {
            Ok(QpMode::Persistent) => Ok(()),
            Ok(QpMode::Accept(sender)) => {
                did_cold_handshake = true;
                let id = &offer.transfer_id;
                handshake_qp_pair(ctx, src_dev, dst_dev, id, &sender, bearer_key).await
            }
            Err(msg) => Err(ctx.err("accept", "accept_bad_json", msg)),
        };
        if let Err(res) = handshake {
            // Unpin before releasing link_guard so a queued waiter on this (src, dst) pair
            // does not immediately collide with our pinned offer and hit 503 rdma_busy.
            pin_guard.unpin(PinRelease::Clean).await;
            return Err(res);
        }
        drop(link_guard);
        if did_cold_handshake {
            if let Err(res) =
                gate_props(ctx, Leg::Pull, auth_headers, api_key, Some(&expected_id)).await
            {
                return Err(pin_guard.fail(PinRelease::Clean, res, ctx.t0).await);
            }
        }

        // A `qp_reset` refusal earns one rebuilt QP and a second pull.
        let pin = &mut pin_guard;
        let (mut status, mut bytes) =
            pull_once(ctx, pin, &offer, session_key, dst_dev, bearer_key).await?;
        if is_qp_reset_reply(status, &bytes) {
            let reset_lock = self.qp_lock(&src.box_name, &dst.box_name);
            let Ok(reset_guard) = tokio::time::timeout_at(ctx.deadline, reset_lock.lock()).await
            else {
                let msg = "fetch deadline exceeded waiting for QP lock";
                let res = ctx.err("accept", "accept_timeout", msg);
                return Err(pin.fail(PinRelease::Clean, res, ctx.t0).await);
            };
            if let Err(res) =
                reset_and_handshake_qp(ctx, src_dev, dst_dev, &mut offer, bearer_key).await
            {
                pin.unpin(PinRelease::Clean).await;
                return Err(res);
            }
            drop(reset_guard);
            if let Err(res) =
                gate_props(ctx, Leg::Pull, auth_headers, api_key, Some(&expected_id)).await
            {
                return Err(pin.fail(PinRelease::Clean, res, ctx.t0).await);
            }
            (status, bytes) =
                pull_once(ctx, pin, &offer, session_key, dst_dev, bearer_key).await?;
        }

        if status == 200 {
            let pulled: RdmaPullResult = match serde_json::from_slice(&bytes) {
                Ok(r) => r,
                Err(e) => {
                    // Malformed/truncated 200 JSON may mean DMA already ran on dst: quarantine on src!
                    let res = ctx.err("pull", "pull_bad_json", e.to_string());
                    return Err(pin_guard.fail(PinRelease::Quarantine, res, ctx.t0).await);
                }
            };
            pin_guard.unpin(PinRelease::Clean).await;
            ctx.bytes = pulled.bytes;
            ctx.relay_ms = pulled.rdma_ms;
            ctx.attach_ms = pulled.attach_ms;
            return Ok(ctx.ok());
        }

        pin_guard.unpin(release_after_pull_status(status)).await;
        Err(refused_leg(ctx, Leg::Pull, status, &bytes))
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
        let hook = self.on_backend_failed.as_ref();
        let mut ctx = FetchCtx::new("rdma", src, dst, hook, deadline);
        self.run(&mut ctx, session_key, auth_headers)
            .await
            .unwrap_or_else(|res| *res)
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
    api_key: Option<String>,
    cache_transfer_key: Option<String>,
    min_bytes_per_s: u64,
    on_backend_failed: Option<BackendFailureHook>,
}

impl RelayTransport {
    pub fn new(_internal: Option<Arc<dyn InternalApi>>, min_bytes_per_s: u64) -> Self {
        Self {
            api_key: None,
            cache_transfer_key: None,
            min_bytes_per_s,
            on_backend_failed: None,
        }
    }

    pub fn with_backend_api_key(mut self, key: Option<String>) -> Self {
        self.api_key = key;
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

    /// A data-plane `POST`, authorized with the cache-transfer key only.
    fn post(&self, addr: &str, uri: &str) -> http::request::Builder {
        let builder = Request::post(uri)
            .header("Host", addr)
            .header("Connection", "close");
        match self.cache_transfer_key {
            Some(ref key) => builder.header("Authorization", format!("Bearer {key}")),
            None => builder,
        }
    }

    /// Export from `src` and stream the body into `dst`'s import, chunk by chunk.
    async fn run(
        &self,
        ctx: &mut FetchCtx<'_>,
        session_key: &str,
        auth_headers: &HeaderMap,
    ) -> Step<PeerFetchResult> {
        let (src, dst) = (ctx.src, ctx.dst);
        let api_key = self.api_key.as_deref();

        // 1. Fresh server_version + cache_transfer.http check before export.
        let (src_caps, dst_caps) =
            gate_props(ctx, Leg::Export, auth_headers, api_key, None).await?;
        if !(src_caps.enabled && dst_caps.enabled && src_caps.http && dst_caps.http) {
            let msg = "cache_transfer.http=false on endpoint";
            return Err(ctx.err("export", "cache_transfer_disabled", msg));
        }
        let expected_id = src_caps.identity();

        // 2. Open export on src: POST /v1/cache/export.
        let mut src_sender = connect_http1(ctx, src, "export").await?;
        let rem = ctx.remaining("export")?;
        let export_payload = json!({
            "session_key": session_key,
            "deadline_ms": (rem.as_millis() as u64).max(1),
        });
        let export_body = Bytes::from(serde_json::to_vec(&export_payload).unwrap_or_default());
        let export_err = |msg: String| ctx.timed().err("export", "export_error", msg);
        let export_req = self
            .post(&src.addr(), "/v1/cache/export")
            .header("Content-Type", "application/json")
            .header("Content-Length", export_body.len())
            .body(Full::new(export_body))
            .map_err(|e| export_err(e.to_string()))?;
        let src_resp = tokio::time::timeout(rem, src_sender.send_request(export_req))
            .await
            .map_err(|_| {
                let msg = "export response timeout";
                ctx.timed().err("export", "export_timeout", msg)
            })?
            .map_err(|e| export_err(e.to_string()))?;

        ctx.offer_ms = Some(elapsed_ms(ctx.t0));
        let export_status = src_resp.status().as_u16();
        let header = |name: &str| src_resp.headers().get(name).and_then(|v| v.to_str().ok());
        let import_peak = positive_decimal_header(header("x-cache-import-peak"));
        let content_len = header("content-length").and_then(|s| s.trim().parse::<u64>().ok());

        if export_status != 200 {
            let body = read_body_limited(src_resp.into_body(), 65536, ctx.deadline)
                .await
                .unwrap_or_default();
            return Err(refused_leg(ctx, Leg::Export, export_status, &body));
        }
        let Some(export_len) = content_len.filter(|&n| n > 0) else {
            let msg = "missing or zero Content-Length";
            return Err(ctx.err("export", "export_bad_length", msg));
        };

        // Scale transfer deadline by payload size (clamped to prevent Instant overflow on malformed Content-Length).
        if self.min_bytes_per_s > 0 {
            let extra_s = (export_len as f64 / self.min_bytes_per_s as f64).min(86400.0);
            let extra = Duration::from_secs_f64(extra_s);
            ctx.deadline = ctx.deadline.checked_add(extra).unwrap_or(ctx.deadline);
        }

        // 3. Fresh (server_version, pack_identity, settings_key) check before import.
        gate_props(
            ctx,
            Leg::Import,
            auth_headers,
            api_key,
            Some(&expected_id),
        )
        .await?;

        // 4. Open import on dst: POST /v1/cache/import.
        let t_relay = Instant::now();
        let mut dst_sender = connect_http1(ctx, dst, "import").await?;
        let import_deadline_ms = (ctx.remaining("import")?.as_millis() as u64).max(1);
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        let mut imp_builder = self
            .post(&dst.addr(), "/v1/cache/import")
            .header("Content-Type", "application/octet-stream")
            .header("Content-Length", export_len.to_string())
            .header("X-Cache-Deadline-Ms", import_deadline_ms.to_string())
            .header("X-Session-Key", session_key);
        if let Some(ref peak) = import_peak {
            imp_builder = imp_builder.header("X-Cache-Import-Peak", peak);
        }
        let imp_req = imp_builder
            .body(ChannelBody { rx })
            .map_err(|e| ctx.err("import", "import_error", e.to_string()))?;

        let resp_fut = dst_sender.send_request(imp_req);
        tokio::pin!(resp_fut);

        // 5. Stream src -> dst in 2 MB chunks while concurrently checking early dst response!
        // `ctx.bytes` counts what `dst` has been handed.
        let mut src_body = src_resp.into_body();
        let mut buf = BytesMut::with_capacity(RELAY_BUF_BYTES.min(export_len as usize));

        loop {
            tokio::select! {
                biased;
                early = &mut resp_fut => {
                    ctx.relay_ms = Some(elapsed_ms(t_relay));
                    let complete = ctx.bytes >= export_len;
                    return Ok(finish_early_resp(ctx, early, complete).await);
                }
                _ = tokio::time::sleep_until(ctx.deadline) => {
                    ctx.relay_ms = Some(elapsed_ms(t_relay));
                    return Err(ctx.err("relay", "relay_timeout", "relay deadline exceeded"));
                }
                frame_opt = src_body.frame() => {
                    match frame_opt {
                        Some(Ok(frame)) => {
                            let mut slice = frame.data_ref().map_or(&[][..], |d| d.as_ref());
                            while !slice.is_empty() {
                                let space = RELAY_BUF_BYTES.saturating_sub(buf.len());
                                let take = space.min(slice.len());
                                buf.put_slice(&slice[..take]);
                                slice = &slice[take..];

                                if buf.len() >= RELAY_BUF_BYTES {
                                    let chunk = buf.split().freeze();
                                    send_chunk_or_early(ctx, &tx, &mut resp_fut, chunk, t_relay)
                                        .await?;
                                }
                            }
                        }
                        Some(Err(e)) => {
                            let outcome = if is_short_body_error(&e) {
                                "relay_short"
                            } else {
                                "relay_error"
                            };
                            ctx.relay_ms = Some(elapsed_ms(t_relay));
                            return Err(ctx.err("relay", outcome, e.to_string()));
                        }
                        None => {
                            // EOF on src. Flush remaining buffer if any.
                            if !buf.is_empty() {
                                let chunk = buf.split().freeze();
                                send_chunk_or_early(ctx, &tx, &mut resp_fut, chunk, t_relay)
                                    .await?;
                            }
                            break;
                        }
                    }
                }
            }
        }

        ctx.relay_ms = Some(elapsed_ms(t_relay));
        if ctx.bytes < export_len {
            let msg = format!("short export body: relayed {} < {export_len}", ctx.bytes);
            return Err(ctx.err("relay", "relay_short", msg));
        }

        // Close sender so dst knows body is complete, then await final import status.
        drop(tx);
        let t_import = Instant::now();
        let import_err = |outcome: &str, msg: String| {
            let mut late = *ctx;
            late.attach_ms = Some(elapsed_ms(t_import));
            late.err("import", outcome, msg)
        };
        let now = tokio::time::Instant::now();
        if now >= ctx.deadline {
            let msg = "import deadline exceeded".to_string();
            return Err(import_err("import_timeout", msg));
        }
        let rem = ctx.deadline.saturating_duration_since(now);
        let resp = tokio::time::timeout(rem, &mut resp_fut)
            .await
            .map_err(|_| import_err("import_timeout", "import response timeout".to_string()))?
            .map_err(|e| import_err("import_error", e.to_string()))?;
        let status = resp.status().as_u16();
        let body = read_body_limited(resp.into_body(), 65536, ctx.deadline)
            .await
            .map_err(|err| match err {
                ReadBodyErr::Timeout => {
                    import_err("import_timeout", "import body timeout".to_string())
                }
                ReadBodyErr::Io => {
                    import_err("import_error", "import body read error".to_string())
                }
            })?;
        ctx.attach_ms = Some(elapsed_ms(t_import));

        if status != 200 {
            return Err(refused_leg(ctx, Leg::Import, status, &body));
        }
        Ok(ctx.ok())
    }
}

enum ReadBodyErr {
    Timeout,
    Io,
}

async fn read_body_limited(
    body: hyper::body::Incoming,
    limit: usize,
    deadline: tokio::time::Instant,
) -> Result<Vec<u8>, ReadBodyErr> {
    let mut body = body;
    let mut out = Vec::new();
    while out.len() < limit {
        if tokio::time::Instant::now() >= deadline {
            return Err(ReadBodyErr::Timeout);
        }
        match tokio::time::timeout_at(deadline, body.frame()).await {
            Ok(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    let take = (limit - out.len()).min(data.len());
                    out.extend_from_slice(&data[..take]);
                }
            }
            Ok(Some(Err(_))) => return Err(ReadBodyErr::Io),
            Ok(None) => break,
            Err(_) => return Err(ReadBodyErr::Timeout),
        }
    }
    Ok(out)
}

/// Classify a `dst` import reply that ended the stream: a 200 counts only if `complete`.
async fn finish_early_resp(
    ctx: &FetchCtx<'_>,
    early: Result<hyper::Response<hyper::body::Incoming>, hyper::Error>,
    complete: bool,
) -> PeerFetchResult {
    let resp = match early {
        Ok(resp) => resp,
        Err(e) => return *ctx.err("import", "import_error", e.to_string()),
    };
    let status = resp.status().as_u16();
    let body = read_body_limited(resp.into_body(), 65536, ctx.deadline)
        .await
        .unwrap_or_default();
    if status == 200 && complete {
        return PeerFetchResult {
            attach_ms: Some(0.0),
            ..ctx.ok()
        };
    }
    *refused_leg(ctx, Leg::Import, status, &body)
}

/// Open one relay leg's HTTP/1 connection, failing as `<stage>_*`.
async fn connect_http1<B>(
    ctx: &FetchCtx<'_>,
    backend: &BackendSpec,
    stage: &str,
) -> Step<http1::SendRequest<B>>
where
    B: http_body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let timeout = CONNECT_TIMEOUT.min(ctx.remaining(stage)?);
    let stream = match tokio::time::timeout(timeout, TcpStream::connect(backend.addr())).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            ctx.mark_failed(backend, &format!("connect: {e}"));
            let outcome = format!("{stage}_connect_error");
            return Err(ctx.timed().err(stage, outcome, ""));
        }
        Err(_) => {
            ctx.mark_failed(backend, "connect: timed out");
            let msg = format!("{stage} connect timeout");
            return Err(ctx.timed().err(stage, format!("{stage}_timeout"), msg));
        }
    };
    let (sender, conn) = http1::handshake(TokioIo::new(stream)).await.map_err(|e| {
        let outcome = format!("{stage}_error");
        ctx.timed().err(stage, outcome, e.to_string())
    })?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(sender)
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
        deadline: tokio::time::Instant,
    ) -> PeerFetchResult {
        let hook = self.on_backend_failed.as_ref();
        let mut ctx = FetchCtx::new("relay", src, dst, hook, deadline);
        self.run(&mut ctx, session_key, auth_headers)
            .await
            .unwrap_or_else(|res| *res)
    }
}

fn is_short_body_error(err: &hyper::Error) -> bool {
    err.is_incomplete_message()
        || std::iter::successors(std::error::Error::source(err), |e| e.source()).any(|e| {
            e.downcast_ref::<std::io::Error>()
                .is_some_and(|io| io.kind() == std::io::ErrorKind::UnexpectedEof)
        })
}

/// Hand `chunk` to the import stream, unless `dst` answers or the deadline passes first.
async fn send_chunk_or_early<F>(
    ctx: &mut FetchCtx<'_>,
    tx: &mpsc::Sender<Result<Frame<Bytes>, std::io::Error>>,
    resp_fut: &mut Pin<&mut F>,
    chunk: Bytes,
    t_relay: Instant,
) -> Step<()>
where
    F: std::future::Future<Output = Result<hyper::Response<hyper::body::Incoming>, hyper::Error>>,
{
    let len = chunk.len() as u64;
    tokio::select! {
        biased;
        early = &mut *resp_fut => {
            ctx.relay_ms = Some(elapsed_ms(t_relay));
            Err(Box::new(finish_early_resp(ctx, early, false).await))
        }
        _ = tokio::time::sleep_until(ctx.deadline) => {
            ctx.relay_ms = Some(elapsed_ms(t_relay));
            Err(ctx.err("import", "import_timeout", "import send deadline exceeded"))
        }
        send_res = tx.send(Ok(Frame::data(chunk))) => {
            if send_res.is_ok() {
                ctx.bytes += len;
                return Ok(());
            }
            ctx.relay_ms = Some(elapsed_ms(t_relay));
            // Channel closed because dst connection terminated; check if early response arrived.
            let rem = ctx
                .deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .min(Duration::from_millis(500));
            if let Ok(Ok(resp)) = tokio::time::timeout(rem, &mut *resp_fut).await {
                return Err(Box::new(finish_early_resp(ctx, Ok(resp), false).await));
            }
            Err(ctx.err("import", "import_error", "import stream closed"))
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
    WaitedFailed { result: PeerFetchResult },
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

#[derive(Default)]
struct PeerFetchTelemetry {
    bytes_with_duration: u64,
    secs_total: f64,
    last: Option<Value>,
}

fn compute_transfer_rates(bytes: u64, secs: f64) -> (Option<f64>, Option<f64>) {
    if bytes == 0 || !secs.is_finite() || secs <= 0.0 {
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
    /// `None` once a result has been published.
    tx: Option<watch::Sender<Option<PeerFetchResult>>>,
    _inflight_guard: Arc<InflightGuard>,
}

impl LeaderFlightCleanup {
    /// Publish to waiters, then drop the entry and the inflight hold.
    fn finish(mut self, res: PeerFetchResult) {
        if let Some(tx) = self.tx.take() {
            // `send` would discard the value with no receivers yet, and a follower that found
            // the entry just before its removal would then report a timeout.
            tx.send_replace(Some(res));
            self.remove_entry(&tx);
        }
    }

    fn remove_entry(&self, tx: &watch::Sender<Option<PeerFetchResult>>) {
        let mut guard = lock_unpoisoned(&self.in_flight);
        if guard.get(&self.key).is_some_and(|e| e.tx.same_channel(tx)) {
            guard.remove(&self.key);
        }
    }
}

impl Drop for LeaderFlightCleanup {
    fn drop(&mut self) {
        let Some(tx) = self.tx.take() else {
            return;
        };
        self.remove_entry(&tx);
        let res = failure("cancelled", "export", "cancelled", "leader fetch cancelled");
        tx.send_replace(Some(res));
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
                leader_dst: String,
                rx: watch::Receiver<Option<PeerFetchResult>>,
            },
        }

        let role = {
            let mut guard = lock_unpoisoned(&self.in_flight);
            if let Some(entry) = guard.get(key) {
                FlightRole::Follower {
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
                        if leader_dst != dst.name {
                            let msg =
                                format!("in-flight transfer targeted {leader_dst}, not {}", dst.name);
                            let mismatch = PeerFetchResult {
                                total_ms: res.total_ms,
                                ..failure("coordinator", "skipped", "skipped:different_dst", msg)
                            };
                            return FetchOutcome::WaitedFailed { result: mismatch };
                        }
                        if res.ok {
                            FetchOutcome::WaitedImported(res)
                        } else {
                            FetchOutcome::WaitedFailed { result: res }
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

        let cleanup = LeaderFlightCleanup {
            key: key.to_string(),
            in_flight: Arc::clone(&self.in_flight),
            tx: Some(tx),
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
            let mut stages = lock_unpoisoned(&self.counters.failed_by_stage);
            *stages.entry(stage.to_string()).or_insert(0) += 1;
        }

        let transfer_secs = if res.total_ms > 0.0 {
            res.total_ms / 1000.0
        } else {
            wall_secs.max(1e-6)
        };
        let (_, last_gb_per_s) = compute_transfer_rates(res.bytes, transfer_secs);
        {
            let mut tel = lock_unpoisoned(&self.counters.telemetry);
            if res.ok && res.bytes > 0 {
                tel.bytes_with_duration = tel.bytes_with_duration.saturating_add(res.bytes);
                tel.secs_total += transfer_secs;
            }
            tel.last = Some(json!({
                "src": src.name,
                "dst": dst.name,
                "transport": res.transport,
                "bytes": res.bytes,
                "gb_per_s": last_gb_per_s,
                "stage_ms": stage_ms(&res),
                "outcome": res.outcome,
            }));
        }

        self.emit_log(key, src, dst, &res);

        cleanup.finish(res.clone());

        FetchOutcome::Leader(res)
    }

    fn emit_log(&self, key: &str, src: &BackendSpec, dst: &BackendSpec, res: &PeerFetchResult) {
        let Some(ref log_fn) = self.log_fn else {
            return;
        };
        let gb_per_s = compute_transfer_rates(res.bytes, res.total_ms / 1000.0)
            .1
            .map(|g| (g * 1000.0).round() / 1000.0);
        let mut entry = json!({
            "ts": crate::types::unix_now_s(),
            "event": "peer_fetch",
            "key": key,
            "src": src.name,
            "dst": dst.name,
            "transport": res.transport,
            "bytes": res.bytes,
            "stage_ms": stage_ms(res),
            "gb_per_s": gb_per_s,
            "outcome": res.outcome,
        });
        if !res.ok && !res.message.is_empty() {
            let msg: String = res.message.chars().take(512).collect();
            entry["message"] = Value::String(msg);
        }
        log_fn(entry);
    }

    pub fn active_count(&self) -> usize {
        lock_unpoisoned(&self.in_flight).len()
    }

    /// Snapshot for `/stats.json["cluster"]["peer_fetch"]`.
    pub fn stats(&self) -> Value {
        let count = |c: &AtomicU64| c.load(Ordering::Relaxed);
        let c = &self.counters;
        let failed_by_stage = json!(*lock_unpoisoned(&c.failed_by_stage));
        let (bytes_per_s, gb_per_s, last) = {
            let tel = lock_unpoisoned(&c.telemetry);
            let (bps, gbps) = compute_transfer_rates(tel.bytes_with_duration, tel.secs_total);
            (bps, gbps, tel.last.clone())
        };
        json!({
            "total": count(&c.total),
            "imported": count(&c.imported),
            "rdma": count(&c.rdma),
            "relay": count(&c.relay),
            "fallback": count(&c.fallback),
            "failed": count(&c.failed),
            "bytes_total": count(&c.bytes_total),
            "bytes_per_s": bytes_per_s,
            "gb_per_s": gb_per_s,
            "active": self.active_count(),
            "failed_by_stage": failed_by_stage,
            "last": last,
        })
    }
}

fn stage_ms(res: &PeerFetchResult) -> Value {
    json!({
        "offer": res.offer_ms,
        "transfer": res.transfer_ms,
        "attach": res.attach_ms,
        "total": res.total_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_follower_subscribing_after_publish_still_reads_the_result() {
        let (tx, rx) = watch::channel(None);
        drop(rx);
        let cleanup = LeaderFlightCleanup {
            key: "k".to_string(),
            in_flight: Arc::default(),
            tx: Some(tx.clone()),
            _inflight_guard: Arc::new(InflightGuard::acquire(None, &[])),
        };
        cleanup.finish(failure("rdma", "pull", "pull_500", "boom"));
        let seen = tx.subscribe().borrow().clone();
        assert_eq!(seen.map(|r| r.outcome).as_deref(), Some("pull_500"));
    }
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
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
            preferred: false,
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
                let mut listener = Some(l);
                for served in 1..=props_count {
                    let l = listener.as_ref().expect("open until the last reply");
                    let accepted = l.accept().await;
                    // Refuse connects before the last reply. Another test's fork can hold the
                    // closed listener open until it execs, so wait until the port says no.
                    if served == props_count {
                        listener = None;
                        while tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                    }
                    if let Ok((mut s, _)) = accepted {
                        let mut buf = [0u8; 1024];
                        let _ = s.read(&mut buf).await;
                        let _ = s.write_all(props_hdr.as_bytes()).await;
                        let _ = s.shutdown().await;
                    }
                }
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

        // Without backend_api_key, client auth header authenticates /props while unauthenticated
        // requests stay rejected (no router-key injection inside transport).
        let mut client_hdrs = HeaderMap::new();
        client_hdrs.insert(
            "authorization",
            HeaderValue::from_static("Bearer backend-serving-key"),
        );
        let res_client = unauth_relay
            .transfer(
                &backend_spec("S1", src_port, "studio1"),
                &backend_spec("S2", dst_port, "studio2"),
                "sess-client-wins",
                &client_hdrs,
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(res_client.ok, "client auth header must authenticate /props when backend_api_key is unset: {res_client:?}");

        src_task.abort();
        dst_task.abort();
    }

    #[test]
    fn parse_props_report_validates_optional_identity_fields() {
        let valid_hex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let legacy = json!({
            "server_version": "v1",
            "cache_transfer": { "enabled": true, "http": true, "rdma": true }
        });
        let parsed = parse_props_report(&legacy).unwrap();
        assert_eq!(parsed.pack_identity, None);
        assert_eq!(parsed.settings_key, None);

        // Explicit null matches sushi when identity is unavailable.
        let nulls = json!({
            "server_version": "v1",
            "pack_identity": null,
            "settings_key": null,
            "cache_transfer": { "enabled": true }
        });
        let parsed_null = parse_props_report(&nulls).unwrap();
        assert_eq!(parsed_null.pack_identity, None);
        assert_eq!(parsed_null.settings_key, None);

        let full = json!({
            "server_version": "v1",
            "pack_identity": valid_hex,
            "settings_key": valid_hex,
            "cache_transfer": { "enabled": true, "http": true, "rdma": false }
        });
        let parsed_full = parse_props_report(&full).unwrap();
        assert_eq!(parsed_full.pack_identity.as_deref(), Some(valid_hex));
        assert_eq!(parsed_full.settings_key.as_deref(), Some(valid_hex));

        // Literal 80-byte valid / 81-byte rejected boundary checks for both fields.
        let max_valid = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        assert_eq!(max_valid.len(), 80);
        let max_ok = json!({
            "server_version": "v1",
            "pack_identity": max_valid,
            "settings_key": max_valid,
            "cache_transfer": { "enabled": true }
        });
        let parsed_max = parse_props_report(&max_ok).unwrap();
        assert_eq!(parsed_max.pack_identity.as_deref(), Some(max_valid));
        assert_eq!(parsed_max.settings_key.as_deref(), Some(max_valid));

        let over_max = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        assert_eq!(over_max.len(), 81);
        for bad in [
            json!(1234),
            json!(true),
            json!([]),
            json!(""),
            json!("   "),
            json!(" abc "),
            json!("abc\n"),
            json!("é"),
            json!(over_max),
        ] {
            let v_pack = json!({
                "server_version": "v1",
                "pack_identity": bad.clone(),
                "settings_key": valid_hex,
                "cache_transfer": { "enabled": true }
            });
            assert!(
                parse_props_report(&v_pack).is_none(),
                "malformed pack_identity must fail closed: {bad}"
            );
            let v_settings = json!({
                "server_version": "v1",
                "pack_identity": valid_hex,
                "settings_key": bad.clone(),
                "cache_transfer": { "enabled": true }
            });
            assert!(
                parse_props_report(&v_settings).is_none(),
                "malformed settings_key must fail closed: {bad}"
            );
        }
    }

    #[tokio::test]
    async fn props_gate_rejects_one_sided_absent_and_reload_during_transfer() {
        let pack_a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let pack_b = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let set_a = "1111111111111111111111111111111111111111111111111111111111111111";
        let set_b = "2222222222222222222222222222222222222222222222222222222222222222";

        let props_with = |pack: Option<&str>, settings: Option<&str>| {
            let mut body = json!({
                "server_version": "v1",
                "cache_transfer": { "enabled": true, "http": true, "rdma": true }
            });
            if let Some(p) = pack {
                body["pack_identity"] = json!(p);
            }
            if let Some(s) = settings {
                body["settings_key"] = json!(s);
            }
            Response::builder()
                .status(200)
                .header("Content-Type", "application/json")
                .body(Full::new(Bytes::from(body.to_string())))
                .unwrap()
        };

        let rdma_offer_response = |transfer_id: &str, qp_mode: &str| {
            let mut body = json!({
                "transfer_id": transfer_id,
                "server_version": "v1",
                "byte_len": 1024,
                "rdma_dev": "rdma_en2",
                "qp_mode": qp_mode,
                "regions": [],
                "expires_ms": 5000
            });
            if qp_mode == "accept" {
                body["gid"] = json!("fe80::1");
                body["qpn"] = json!(2);
                body["psn"] = json!(2);
            }
            Response::builder()
                .status(200)
                .header("Content-Type", "application/json")
                .body(Full::new(Bytes::from(body.to_string())))
                .unwrap()
        };

        // 1. Equal server_version + one-sided missing pack_identity -> terminal mixed_build.
        let (s1_port, s1_task) = spawn_mock_backend(move |req| async move {
            let _ = req.into_body().collect().await;
            props_with(Some(pack_a), Some(set_a))
        })
        .await;
        let (s2_port, s2_task) = spawn_mock_backend(move |req| async move {
            let _ = req.into_body().collect().await;
            props_with(None, Some(set_a))
        })
        .await;
        let rdma = RdmaTransport::new(vec![link_s1_s2()], None, 5000);
        let relay = RelayTransport::new(None, 50_000_000);
        let r_one_sided = rdma
            .transfer(
                &backend_spec("S1", s1_port, "studio1"),
                &backend_spec("S2", s2_port, "studio2"),
                "sess-1",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!r_one_sided.ok);
        assert_eq!(r_one_sided.outcome, "mixed_build");
        assert!(r_one_sided.terminal);
        assert!(r_one_sided.message.contains("pack_identity"));
        s1_task.abort();
        s2_task.abort();

        // 1b. Equal server_version + equal pack_identity + one-sided missing settings_key -> terminal mixed_build.
        let (sk1_port, sk1_task) = spawn_mock_backend(move |req| async move {
            let _ = req.into_body().collect().await;
            props_with(Some(pack_a), Some(set_a))
        })
        .await;
        let (sk2_port, sk2_task) = spawn_mock_backend(move |req| async move {
            let _ = req.into_body().collect().await;
            props_with(Some(pack_a), None)
        })
        .await;
        let r_one_sided_settings = rdma
            .transfer(
                &backend_spec("S1", sk1_port, "studio1"),
                &backend_spec("S2", sk2_port, "studio2"),
                "sess-1b",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!r_one_sided_settings.ok);
        assert_eq!(r_one_sided_settings.outcome, "mixed_build");
        assert!(r_one_sided_settings.terminal);
        assert!(r_one_sided_settings.message.contains("settings_key"));
        sk1_task.abort();
        sk2_task.abort();

        // 2. RDMA A->B pack_identity reload at unchanged server_version between offer and pull
        //    -> terminal mixed_build, DELETE ?clean=1, and zero relay retry.
        let polls = Arc::new(AtomicUsize::new(0));
        let clean_unpins = Arc::new(AtomicUsize::new(0));
        let export_hits = Arc::new(AtomicUsize::new(0));
        let polls_s = Arc::clone(&polls);
        let clean_s = Arc::clone(&clean_unpins);
        let export_s = Arc::clone(&export_hits);
        let (rs_port, rs_task) = spawn_mock_backend(move |req| {
            let polls = Arc::clone(&polls_s);
            let clean = Arc::clone(&clean_s);
            let export_hits = Arc::clone(&export_s);
            async move {
                let method = req.method().clone();
                let path = req.uri().path().to_string();
                let query = req.uri().query().unwrap_or("").to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    let n = polls.fetch_add(1, Ordering::SeqCst);
                    let pack = if n == 0 { pack_a } else { pack_b };
                    return props_with(Some(pack), Some(set_a));
                }
                if method == Method::POST && path == "/v1/cache/export" {
                    export_hits.fetch_add(1, Ordering::SeqCst);
                    return Response::builder()
                        .status(200)
                        .header("Content-Length", "4")
                        .body(Full::new(Bytes::from_static(b"abcd")))
                        .unwrap();
                }
                if method == Method::POST && path == "/v1/cache/rdma/offer" {
                    return rdma_offer_response("t-reload", "persistent");
                }
                if method == Method::DELETE && path == "/v1/cache/rdma/offer/t-reload" {
                    if query.contains("clean=1") {
                        clean.fetch_add(1, Ordering::SeqCst);
                    }
                    return Response::builder().status(204).body(Full::new(Bytes::new())).unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;
        let polls_d = Arc::new(AtomicUsize::new(0));
        let polls_d_c = Arc::clone(&polls_d);
        let (rd_port, rd_task) = spawn_mock_backend(move |req| {
            let polls_d = Arc::clone(&polls_d_c);
            async move {
                let path = req.uri().path().to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    let n = polls_d.fetch_add(1, Ordering::SeqCst);
                    let pack = if n == 0 { pack_a } else { pack_b };
                    return props_with(Some(pack), Some(set_a));
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;
        let rdma_reload = RdmaTransport::new(vec![link_s1_s2()], None, 5000);
        let ladder = AutoTransport::new(TransportMode::Auto, rdma_reload, RelayTransport::new(None, 50_000_000));
        let (res_reload, fell_back) = ladder
            .transfer_with_meta(
                &backend_spec("S1", rs_port, "studio1"),
                &backend_spec("S2", rd_port, "studio2"),
                "sess-reload",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!res_reload.ok);
        assert!(!fell_back, "mixed_build must never fall back to relay");
        assert_eq!(res_reload.outcome, "mixed_build");
        assert!(res_reload.terminal);
        assert!(res_reload.message.contains("pack_identity changed since export"));
        assert_eq!(clean_unpins.load(Ordering::SeqCst), 1, "must unpin with ?clean=1");
        assert_eq!(export_hits.load(Ordering::SeqCst), 0, "must never retry via relay");
        rs_task.abort();
        rd_task.abort();

        // 3. Relay A->B settings_key reload between export and import -> terminal mixed_build.
        let rpolls_s = Arc::new(AtomicUsize::new(0));
        let rpolls_s_c = Arc::clone(&rpolls_s);
        let (es_port, es_task) = spawn_mock_backend(move |req| {
            let p = Arc::clone(&rpolls_s_c);
            async move {
                let path = req.uri().path().to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    let n = p.fetch_add(1, Ordering::SeqCst);
                    let set = if n == 0 { set_a } else { set_b };
                    return props_with(Some(pack_a), Some(set));
                }
                if path == "/v1/cache/export" {
                    return Response::builder()
                        .status(200)
                        .header("Content-Length", "4")
                        .body(Full::new(Bytes::from_static(b"abcd")))
                        .unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;
        let rpolls_d = Arc::new(AtomicUsize::new(0));
        let rpolls_d_c = Arc::clone(&rpolls_d);
        let (ed_port, ed_task) = spawn_mock_backend(move |req| {
            let p = Arc::clone(&rpolls_d_c);
            async move {
                let path = req.uri().path().to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    let n = p.fetch_add(1, Ordering::SeqCst);
                    let set = if n == 0 { set_a } else { set_b };
                    return props_with(Some(pack_a), Some(set));
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;
        let r_relay_reload = relay
            .transfer(
                &backend_spec("S1", es_port, "studio1"),
                &backend_spec("S2", ed_port, "studio2"),
                "sess-relay-reload",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!r_relay_reload.ok);
        assert_eq!(r_relay_reload.outcome, "mixed_build");
        assert!(r_relay_reload.terminal);
        assert!(r_relay_reload.message.contains("settings_key changed since export"));
        es_task.abort();
        ed_task.abort();

        // 4. Both src and dst reload pack_identity A->B during 409 qp_reset recovery at unchanged
        //    server_version -> terminal mixed_build (changed since export), DELETE ?clean=1, no 2nd pull.
        let drifted = Arc::new(AtomicBool::new(false));
        let clean_qpr = Arc::new(AtomicUsize::new(0));
        let drifted_s = Arc::clone(&drifted);
        let clean_qpr_s = Arc::clone(&clean_qpr);
        let (qs_port, qs_task) = spawn_mock_backend(move |req| {
            let drifted = Arc::clone(&drifted_s);
            let clean = Arc::clone(&clean_qpr_s);
            async move {
                let method = req.method().clone();
                let path = req.uri().path().to_string();
                let query = req.uri().query().unwrap_or("").to_string();
                let req_body = req.into_body().collect().await.unwrap().to_bytes();
                if path == "/props" {
                    let pack = if drifted.load(Ordering::SeqCst) { pack_b } else { pack_a };
                    return props_with(Some(pack), Some(set_a));
                }
                if method == Method::POST && path == "/v1/cache/rdma/offer" {
                    return rdma_offer_response("t-qpr", "persistent");
                }
                if method == Method::POST && path == "/v1/cache/rdma/accept" {
                    let v: Value = serde_json::from_slice(&req_body).unwrap_or(Value::Null);
                    let reply = if v.get("reset").and_then(Value::as_bool) == Some(true) {
                        json!({"status": "init", "gid": "fe80::1", "qpn": 2, "psn": 2})
                    } else {
                        json!({"status": "ready", "gid": "fe80::1", "qpn": 2, "psn": 2})
                    };
                    return Response::builder()
                        .status(200)
                        .header("Content-Type", "application/json")
                        .body(Full::new(Bytes::from(reply.to_string())))
                        .unwrap();
                }
                if method == Method::DELETE && path == "/v1/cache/rdma/offer/t-qpr" {
                    if query.contains("clean=1") {
                        clean.fetch_add(1, Ordering::SeqCst);
                    }
                    return Response::builder().status(204).body(Full::new(Bytes::new())).unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;
        let pull_hits = Arc::new(AtomicUsize::new(0));
        let pull_hits_d = Arc::clone(&pull_hits);
        let drifted_d = Arc::clone(&drifted);
        let (qd_port, qd_task) = spawn_mock_backend(move |req| {
            let pull_hits = Arc::clone(&pull_hits_d);
            let drifted = Arc::clone(&drifted_d);
            async move {
                let path = req.uri().path().to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    let pack = if drifted.load(Ordering::SeqCst) { pack_b } else { pack_a };
                    return props_with(Some(pack), Some(set_a));
                }
                if path == "/v1/cache/rdma/pull" {
                    let n = pull_hits.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        drifted.store(true, Ordering::SeqCst);
                        return Response::builder()
                            .status(409)
                            .header("Content-Type", "application/json")
                            .body(Full::new(Bytes::from(r#"{"error":{"reason":"qp_reset"}}"#)))
                            .unwrap();
                    }
                    let body = json!({"status": "imported", "bytes": 4096});
                    return Response::builder()
                        .status(200)
                        .header("Content-Type", "application/json")
                        .body(Full::new(Bytes::from(body.to_string())))
                        .unwrap();
                }
                if path == "/v1/cache/rdma/accept" {
                    let body = json!({"status": "ready", "gid": "fe80::2", "qpn": 3, "psn": 3});
                    return Response::builder()
                        .status(200)
                        .header("Content-Type", "application/json")
                        .body(Full::new(Bytes::from(body.to_string())))
                        .unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;
        let rdma_qpr = RdmaTransport::new(vec![link_s1_s2()], None, 5000);
        let r_qpr = rdma_qpr
            .transfer(
                &backend_spec("S1", qs_port, "studio1"),
                &backend_spec("S2", qd_port, "studio2"),
                "sess-qpr-drift",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!r_qpr.ok);
        assert_eq!(r_qpr.outcome, "mixed_build", "qp_reset drift must refuse as mixed_build: {r_qpr:?}");
        assert!(r_qpr.terminal);
        assert!(r_qpr.message.contains("pack_identity changed since export"));
        assert_eq!(pull_hits.load(Ordering::SeqCst), 1, "must not issue a second pull after drift");
        assert_eq!(clean_qpr.load(Ordering::SeqCst), 1, "must clean-unpin after drift");
        qs_task.abort();
        qd_task.abort();

        // 5. Cold RDMA (qp_mode=accept) both src and dst reload pack_identity A->B during dst:/accept
        //    at unchanged server_version -> terminal mixed_build (changed since export), DELETE ?clean=1, 0 pulls.
        let cold_drifted = Arc::new(AtomicBool::new(false));
        let clean_cold = Arc::new(AtomicUsize::new(0));
        let cold_drifted_s = Arc::clone(&cold_drifted);
        let clean_cold_s = Arc::clone(&clean_cold);
        let (cs_port, cs_task) = spawn_mock_backend(move |req| {
            let drifted = Arc::clone(&cold_drifted_s);
            let clean = Arc::clone(&clean_cold_s);
            async move {
                let method = req.method().clone();
                let path = req.uri().path().to_string();
                let query = req.uri().query().unwrap_or("").to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    let pack = if drifted.load(Ordering::SeqCst) { pack_b } else { pack_a };
                    return props_with(Some(pack), Some(set_a));
                }
                if method == Method::POST && path == "/v1/cache/rdma/offer" {
                    return rdma_offer_response("t-cold", "accept");
                }
                if method == Method::POST && path == "/v1/cache/rdma/accept" {
                    let body = json!({"status": "ready", "gid": "fe80::1", "qpn": 2, "psn": 2});
                    return Response::builder()
                        .status(200)
                        .header("Content-Type", "application/json")
                        .body(Full::new(Bytes::from(body.to_string())))
                        .unwrap();
                }
                if method == Method::DELETE && path == "/v1/cache/rdma/offer/t-cold" {
                    if query.contains("clean=1") {
                        clean.fetch_add(1, Ordering::SeqCst);
                    }
                    return Response::builder().status(204).body(Full::new(Bytes::new())).unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;
        let cold_pulls = Arc::new(AtomicUsize::new(0));
        let cold_pulls_d = Arc::clone(&cold_pulls);
        let cold_drifted_d = Arc::clone(&cold_drifted);
        let (cd_port, cd_task) = spawn_mock_backend(move |req| {
            let pulls = Arc::clone(&cold_pulls_d);
            let drifted = Arc::clone(&cold_drifted_d);
            async move {
                let path = req.uri().path().to_string();
                let _ = req.into_body().collect().await;
                if path == "/props" {
                    let pack = if drifted.load(Ordering::SeqCst) { pack_b } else { pack_a };
                    return props_with(Some(pack), Some(set_a));
                }
                if path == "/v1/cache/rdma/accept" {
                    drifted.store(true, Ordering::SeqCst);
                    let body = json!({"status": "ready", "gid": "fe80::2", "qpn": 3, "psn": 3});
                    return Response::builder()
                        .status(200)
                        .header("Content-Type", "application/json")
                        .body(Full::new(Bytes::from(body.to_string())))
                        .unwrap();
                }
                if path == "/v1/cache/rdma/pull" {
                    pulls.fetch_add(1, Ordering::SeqCst);
                    let body = json!({"status": "imported", "bytes": 4096});
                    return Response::builder()
                        .status(200)
                        .header("Content-Type", "application/json")
                        .body(Full::new(Bytes::from(body.to_string())))
                        .unwrap();
                }
                Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
            }
        })
        .await;
        let rdma_cold = RdmaTransport::new(vec![link_s1_s2()], None, 5000);
        let r_cold = rdma_cold
            .transfer(
                &backend_spec("S1", cs_port, "studio1"),
                &backend_spec("S2", cd_port, "studio2"),
                "sess-cold-drift",
                &HeaderMap::new(),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(!r_cold.ok);
        assert_eq!(r_cold.outcome, "mixed_build", "cold accept drift must refuse as mixed_build: {r_cold:?}");
        assert!(r_cold.terminal);
        assert!(r_cold.message.contains("pack_identity changed since export"));
        assert_eq!(cold_pulls.load(Ordering::SeqCst), 0, "must issue 0 pulls after cold accept drift");
        assert_eq!(clean_cold.load(Ordering::SeqCst), 1, "must clean-unpin after cold accept drift");
        cs_task.abort();
        cd_task.abort();
    }

    use crate::cluster::mover::MoveVerdict;

    const LEGS: [Leg; 4] = [Leg::Offer, Leg::Pull, Leg::Export, Leg::Import];

    fn reply(status: u16, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
        Response::builder()
            .status(status)
            .body(Full::new(body.into()))
            .unwrap()
    }

    /// One server for both ends whose transfer legs succeed until `refuse`, which answers
    /// `status` and `body`.
    async fn spawn_refusing_leg(
        refuse: Leg,
        status: u16,
        body: &'static str,
    ) -> (u16, tokio::task::JoinHandle<()>, Arc<StubEvents>) {
        let events = Arc::new(StubEvents::default());
        let seen = Arc::clone(&events);
        let (port, task) = spawn_mock_backend(move |req| {
            let seen = Arc::clone(&seen);
            async move {
                let path = req.uri().path().to_string();
                let query = req.uri().query().unwrap_or("").to_string();
                let _ = req.into_body().collect().await;
                let leg = match path.as_str() {
                    "/props" => return props_response("b1", true, true, true),
                    "/v1/cache/rdma/offer" => Leg::Offer,
                    "/v1/cache/rdma/pull" => Leg::Pull,
                    "/v1/cache/export" => Leg::Export,
                    "/v1/cache/import" => Leg::Import,
                    _ => {
                        seen.unpins.lock().unwrap().push(query);
                        return reply(200, "{}");
                    }
                };
                if leg == Leg::Import {
                    seen.imports.fetch_add(1, Ordering::SeqCst);
                }
                if leg == refuse {
                    return reply(status, body);
                }
                match leg {
                    Leg::Offer => reply(
                        200,
                        r#"{"transfer_id":"t","server_version":"b1","byte_len":8,"rdma_dev":"rdma_en2","qp_mode":"persistent","expires_ms":5000}"#,
                    ),
                    Leg::Export => reply(200, "KV-ENVELOPE"),
                    Leg::Pull | Leg::Import => reply(200, r#"{"status":"imported","bytes":8}"#),
                }
            }
        })
        .await;
        (port, task, events)
    }

    async fn transfer_between(
        transport: &dyn CacheTransport,
        src_port: u16,
        dst_port: u16,
        deadline: Duration,
    ) -> PeerFetchResult {
        transport
            .transfer(
                &backend_spec("S1", src_port, "studio1"),
                &backend_spec("S2", dst_port, "studio2"),
                "sess",
                &HeaderMap::new(),
                tokio::time::Instant::now() + deadline,
            )
            .await
    }

    fn rdma_or_relay(rdma: bool) -> Box<dyn CacheTransport> {
        if rdma {
            Box::new(RdmaTransport::new(vec![link_s1_s2()], None, 5000))
        } else {
            Box::new(RelayTransport::new(None, 50_000_000))
        }
    }

    async fn refuse_at(leg: Leg, status: u16, body: &'static str) -> PeerFetchResult {
        let (port, task, events) = spawn_refusing_leg(leg, status, body).await;
        let transport = rdma_or_relay(leg.is_rdma());
        let res = transfer_between(&*transport, port, port, Duration::from_secs(5)).await;
        task.abort();
        assert!(!res.ok, "{leg:?} {status} {body}");
        assert_eq!(res.stage.as_deref(), Some(leg.name()));
        let unpins = events.unpins.lock().unwrap().clone();
        let expected: &[&str] = match (leg, status) {
            (Leg::Pull, 500) => &["clean=0"],
            (Leg::Pull, _) => &["clean=1"],
            _ => &[],
        };
        assert_eq!(unpins, expected, "{leg:?} {status} {body}");
        res
    }

    #[tokio::test]
    async fn every_leg_classifies_refusals_by_status_and_reason() {
        // (status, body, outcome with `{leg}` filled in, verdict, memory_refused)
        let shared = [
            (503, r#"{"error":{"reason":"memory_refused"}}"#, "{leg}_503", MoveVerdict::Key, true),
            (409, r#"{"error":{"reason":"no_memory","message":"stale or duplicate"}}"#, "{leg}_409", MoveVerdict::Key, true),
            (409, r#"{"error":{"reason":"commit_declined","message":"not a duplicate; no free seat"}}"#, "{leg}_409", MoveVerdict::Key, false),
            (409, r#"{"error":{"reason":"rdma_tp4_active","message":"duplicate"}}"#, "rdma_tp4_active", MoveVerdict::Key, false),
            (503, r#"{"error":{"reason":"rdma_distributed_active"}}"#, "rdma_distributed_active", MoveVerdict::Key, false),
            (409, r#"{"error":{"reason":"mixed_build","message":"duplicate"}}"#, "mixed_build", MoveVerdict::MixedBuild, false),
            (409, r#"{"error":{"reason":"version_mismatch","message":"duplicate"}}"#, "mixed_build", MoveVerdict::MixedBuild, false),
            (409, r#"{"error":{"reason":"identity_pending","message":"duplicate"}}"#, "{leg}_identity_pending", MoveVerdict::Transient, false),
            (503, r#"{"error":{"reason":"unavailable"}}"#, "{leg}_503", MoveVerdict::Transient, false),
            (500, r#"{"error":{"message":"boom"}}"#, "{leg}_500", MoveVerdict::Key, false),
        ];
        for leg in LEGS {
            for (status, body, outcome, verdict, memory_refused) in shared {
                let case = format!("{leg:?} {status} {body}");
                let res = refuse_at(leg, status, body).await;
                assert_eq!(res.outcome, outcome.replace("{leg}", leg.name()), "{case}");
                assert_eq!(res.memory_refused, memory_refused, "{case}");
                assert!(!res.duplicate, "{case}");
                assert_eq!(MoveVerdict::of(&res), verdict, "{case}");
            }

            let res = refuse_at(leg, 422, r#"{"error":{"reason":"identity_mismatch"}}"#).await;
            assert_eq!(res.outcome, format!("{}_422", leg.name()));
            assert!(res.terminal);
            let verdict = match leg {
                Leg::Offer | Leg::Export => MoveVerdict::Unmovable,
                Leg::Pull | Leg::Import => MoveVerdict::Pair,
            };
            assert_eq!(MoveVerdict::of(&res), verdict, "{leg:?}");
        }
    }

    #[tokio::test]
    async fn only_destination_legs_report_an_entry_already_held() {
        for (leg, duplicate) in [
            (Leg::Offer, false),
            (Leg::Pull, true),
            (Leg::Export, false),
            (Leg::Import, true),
        ] {
            let res = refuse_at(leg, 409, r#"{"error":{"reason":"duplicate"}}"#).await;
            assert_eq!(res.outcome, format!("{}_409", leg.name()));
            assert_eq!(res.duplicate, duplicate, "{leg:?}");
            let verdict = if duplicate { MoveVerdict::Flip } else { MoveVerdict::Key };
            assert_eq!(MoveVerdict::of(&res), verdict, "{leg:?}");
            assert!(res.terminal, "{leg:?}");
        }
    }

    #[tokio::test]
    async fn auto_mode_falls_back_only_on_the_statuses_it_did_before() {
        let miss = r#"{"error":{"reason":"cache_miss"}}"#;
        let memory = r#"{"error":{"reason":"memory_refused"}}"#;
        for (leg, status, body, falls_back) in [
            (Leg::Offer, 404, "{}", true),
            (Leg::Offer, 501, "{}", true),
            (Leg::Offer, 503, "{}", true),
            (Leg::Offer, 503, memory, true),
            (Leg::Offer, 404, miss, false),
            (Leg::Offer, 409, r#"{"error":{"reason":"identity_pending"}}"#, false),
            (Leg::Offer, 422, "{}", false),
            (Leg::Pull, 404, "{}", true),
            (Leg::Pull, 503, "{}", true),
            (Leg::Pull, 503, memory, false),
            (Leg::Pull, 404, miss, false),
            (Leg::Pull, 409, r#"{"error":{"reason":"mixed_build"}}"#, false),
        ] {
            let (port, task, events) = spawn_refusing_leg(leg, status, body).await;
            let auto = AutoTransport::new(
                TransportMode::Auto,
                RdmaTransport::new(vec![link_s1_s2()], None, 5000),
                RelayTransport::new(None, 50_000_000),
            );
            let res = transfer_between(&auto, port, port, Duration::from_secs(5)).await;
            task.abort();
            let case = format!("{leg:?} {status} {body}: {res:?}");
            assert_eq!(res.ok, falls_back, "{case}");
            let imports = events.imports.load(Ordering::SeqCst);
            assert_eq!(imports, u64::from(falls_back), "{case}");
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum PropsFault {
        Status(u16),
        BadSchema,
        Hang,
        HangUp,
    }

    /// A `/props`-only peer that answers `healthy_polls` times and then fails every poll.
    async fn spawn_failing_props(
        healthy_polls: usize,
        fault: PropsFault,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let http = |status: u16, body: &str| {
            format!("HTTP/1.1 {status} X\r\nContent-Length: {}\r\n\r\n{body}", body.len())
        };
        let healthy = http(
            200,
            r#"{"server_version":"b1","cache_transfer":{"enabled":true,"http":true,"rdma":true}}"#,
        );
        let failing = match fault {
            PropsFault::Status(status) => http(status, "{}"),
            PropsFault::BadSchema => http(200, "{}"),
            PropsFault::Hang | PropsFault::HangUp => String::new(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let mut hung = Vec::new();
            let mut poll = 0usize;
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let _ = stream.read(&mut [0u8; 4096]).await;
                if poll < healthy_polls {
                    let _ = stream.write_all(healthy.as_bytes()).await;
                } else if matches!(fault, PropsFault::Hang) {
                    hung.push(stream);
                } else {
                    let _ = stream.write_all(failing.as_bytes()).await;
                }
                poll = poll.saturating_add(1);
            }
        });
        (port, task)
    }

    /// Each leg, the `/props` polls that pass before its gate, and the stage it reports.
    const GATES: [(Leg, usize, &str); 4] = [
        (Leg::Offer, 0, "export"),
        (Leg::Pull, 1, "import"),
        (Leg::Export, 0, "export"),
        (Leg::Import, 1, "import"),
    ];

    /// Fail `dst`'s `/props` at one gate of a real transfer.
    async fn fail_props_at(
        (leg, healthy_polls, _): (Leg, usize, &str),
        fault: PropsFault,
        deadline: Duration,
    ) -> PeerFetchResult {
        let (src_port, src_task, events) = spawn_refusing_leg(Leg::Import, 500, "{}").await;
        let (dst_port, dst_task) = spawn_failing_props(healthy_polls, fault).await;
        let res = transfer_between(&*rdma_or_relay(leg.is_rdma()), src_port, dst_port, deadline).await;
        src_task.abort();
        dst_task.abort();
        assert!(!res.ok);
        let unpins = events.unpins.lock().unwrap().clone();
        let expected: &[&str] = if leg == Leg::Pull { &["clean=1"] } else { &[] };
        assert_eq!(unpins, expected, "{fault:?}");
        res
    }

    #[tokio::test]
    async fn every_props_gate_separates_transient_failures_from_mixed_builds() {
        let faults = [
            (PropsFault::Status(500), "props_http_500"),
            (PropsFault::Status(503), "props_http_503"),
            (PropsFault::Hang, "props_timeout"),
            (PropsFault::HangUp, "props_io_error"),
        ];
        let runs = GATES.into_iter().flat_map(|gate| {
            faults.into_iter().map(move |(fault, outcome)| async move {
                let res = fail_props_at(gate, fault, Duration::from_secs(5)).await;
                assert_eq!(res.outcome, outcome);
                assert_eq!(res.stage.as_deref(), Some(gate.2), "{fault:?}");
                assert!(res.terminal, "{fault:?}");
                assert!(res.message.contains("S2"), "{}", res.message);
                assert_eq!(MoveVerdict::of(&res), MoveVerdict::Transient);
            })
        });
        let mut running: tokio::task::JoinSet<()> = runs.collect();
        while let Some(done) = running.join_next().await {
            done.unwrap();
        }

        for gate in GATES {
            let res = fail_props_at(gate, PropsFault::BadSchema, Duration::from_secs(5)).await;
            assert_eq!(res.outcome, "mixed_build");
            for status in [404, 501] {
                let res =
                    fail_props_at(gate, PropsFault::Status(status), Duration::from_secs(5)).await;
                let rdma_offer = gate.0 == Leg::Offer;
                let outcome = if rdma_offer { "rdma_unsupported" } else { "mixed_build" };
                assert_eq!(res.outcome, outcome);
                assert_eq!(res.terminal, !rdma_offer);
            }
        }
    }

    #[tokio::test]
    async fn a_props_poll_cut_short_by_the_fetch_deadline_is_a_stage_timeout() {
        for gate in GATES {
            let res = fail_props_at(gate, PropsFault::Hang, Duration::from_millis(300)).await;
            assert_eq!(res.outcome, format!("{}_timeout", gate.2));
        }
    }
}
