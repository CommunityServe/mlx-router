//! Streaming HTTP/1.1 chunked relay with deliberate `cut` vs `client_gone`, usage extraction, and body buffering.

use std::error::Error as StdError;
use std::fmt;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use http_body_util::{combinators::BoxBody, BodyExt, Empty, Full};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use serde_json::{Map, Value};
use tokio::sync::{mpsc, Notify};

use crate::router::{is_memory_refusal, Router};
use crate::types::BackendSpec;

pub const USAGE_TAIL_BYTES: usize = 8192;
pub const USAGE_BODY_MAX_BYTES: usize = 4 * 1024 * 1024;
pub const REQUEST_ID_HEADER: &str = "X-DS41-Request-Id";
pub const GROUP_HEADER: &str = "X-DS41-Group";
pub const PIN_GROUP_HEADER: &str = "X-DS41-Pin-Group";
pub const SESSION_KEY_HEADER: &str = "X-Session-Key";

/// Hop-by-hop and internal router headers stripped before forwarding.
pub const HOP_HEADERS: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    "x-cache-export",
    "x-session-key",
    "x-ds41-pin-group",
];

/// Returns true if `name` is in `HOP_HEADERS` (case-insensitive).
pub fn is_hop_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    HOP_HEADERS.iter().any(|&h| h == lower)
}

/// Error yielded by `RelayBody::poll_frame` on upstream mid-stream truncation (`cut`),
/// causing `hyper` to abort the TCP connection without writing the `0\r\n\r\n` terminator.
#[derive(Debug, Clone, Copy)]
pub struct RelayCutError;

impl fmt::Display for RelayCutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("upstream response truncated mid-stream")
    }
}

impl StdError for RelayCutError {}

pub type ProxyBody = BoxBody<Bytes, RelayCutError>;

pub fn full_body(data: impl Into<Bytes>) -> ProxyBody {
    Full::new(data.into())
        .map_err(|never| match never {})
        .boxed()
}

pub fn empty_body() -> ProxyBody {
    Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed()
}

/// Bounded tail collector for extracting `usage` and SSE memory refusals from relayed responses.
#[derive(Debug, Clone)]
pub struct UsageTail {
    pub is_stream: bool,
    data: Option<Vec<u8>>,
}

impl UsageTail {
    pub fn new(is_stream: bool) -> Self {
        Self {
            is_stream,
            data: Some(Vec::new()),
        }
    }

    pub fn feed(&mut self, chunk: &[u8]) {
        let Some(buf) = self.data.as_mut() else {
            return;
        };
        buf.extend_from_slice(chunk);
        if self.is_stream {
            if buf.len() > USAGE_TAIL_BYTES {
                let drop_n = buf.len() - USAGE_TAIL_BYTES;
                buf.drain(..drop_n);
            }
        } else if buf.len() > USAGE_BODY_MAX_BYTES {
            self.data = None;
        }
    }

    pub fn usage(&self) -> Option<Value> {
        let buf = self.data.as_ref()?;
        extract_usage(buf, Some(self.is_stream))
    }

    pub fn refused(&self) -> bool {
        let Some(buf) = self.data.as_ref() else {
            return false;
        };
        is_memory_refusal(buf, self.is_stream)
    }
}

fn extract_stream_usage(data: &[u8]) -> Option<Value> {
    let text = String::from_utf8_lossy(data);
    let payloads: Vec<&str> = text
        .lines()
        .filter_map(|l| l.strip_prefix("data:").map(str::trim))
        .collect();
    for payload in payloads.into_iter().rev() {
        let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(payload) else {
            continue;
        };
        if let Some(usage @ Value::Object(_)) = obj.get("usage") {
            return Some(usage.clone());
        }
    }
    None
}

/// Extract the `usage` object from a buffered JSON body or SSE tail.
pub fn extract_usage(data: &[u8], is_stream: Option<bool>) -> Option<Value> {
    if data.is_empty() {
        return None;
    }
    if is_stream == Some(true) {
        return extract_stream_usage(data);
    }
    match serde_json::from_slice::<Value>(data) {
        Ok(Value::Object(obj)) => obj
            .get("usage")
            .filter(|v| v.is_object())
            .cloned(),
        Ok(_) => None,
        Err(_) => {
            if is_stream.is_none() {
                extract_stream_usage(data)
            } else {
                None
            }
        }
    }
}

/// Extract `(prompt_tokens, cached_tokens, completion_tokens)` from an optional `usage` object
/// (supports both OpenAI `prompt_tokens`/`completion_tokens` and Anthropic `input_tokens`/`output_tokens`).
pub fn extract_usage_counts(usage: Option<&Value>) -> (Option<u64>, Option<u64>, Option<u64>) {
    let Some(Value::Object(u)) = usage else {
        return (None, None, None);
    };
    let prompt_tokens = u
        .get("prompt_tokens")
        .or_else(|| u.get("input_tokens"))
        .and_then(|v| v.as_u64());
    let cached_tokens = u
        .get("prompt_tokens_details")
        .and_then(|d| d.as_object())
        .and_then(|d| d.get("cached_tokens"))
        .or_else(|| u.get("cache_read_input_tokens"))
        .and_then(|v| v.as_u64());
    let completion_tokens = u
        .get("completion_tokens")
        .or_else(|| u.get("output_tokens"))
        .and_then(|v| v.as_u64());
    (prompt_tokens, cached_tokens, completion_tokens)
}

/// Non-blocking socket peek to detect client disconnect / EOF / RST while held.
pub fn peek_client_gone(stream: &tokio::net::TcpStream) -> bool {
    let sock = socket2::SockRef::from(stream);
    let mut buf = [MaybeUninit::<u8>::uninit(); 1];
    match sock.peek(&mut buf) {
        Ok(0) => true,
        Ok(_) => false,
        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
        Err(_) => true,
    }
}

/// Result of reading a buffered `400` response from an upstream backend.
pub enum Buffered400 {
    Complete {
        headers: HeaderMap,
        body: Bytes,
    },
    Truncated,
}

/// Read a full `400` response body from upstream with `read_timeout`.
/// Returns `Buffered400::Truncated` if reading fails or fewer bytes arrive than `Content-Length`.
pub async fn read_buffered_400(
    headers: HeaderMap,
    mut body: Incoming,
    read_timeout: Duration,
) -> Buffered400 {
    let expected_len = headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    let mut collected = Vec::new();
    let deadline = tokio::time::Instant::now() + read_timeout;

    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Buffered400::Truncated;
        }
        let rem = deadline - now;
        match tokio::time::timeout(rem, body.frame()).await {
            Ok(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    collected.extend_from_slice(data);
                }
            }
            Ok(Some(Err(_))) => return Buffered400::Truncated,
            Ok(None) => break,
            Err(_) => return Buffered400::Truncated,
        }
    }

    if let Some(cl) = expected_len {
        if (collected.len() as u64) < cl {
            return Buffered400::Truncated;
        }
    }

    Buffered400::Complete {
        headers,
        body: Bytes::from(collected),
    }
}

/// Build an HTTP response from upstream buffered headers + body, stripping HOP headers
/// and adding `X-DS41-Group`.
pub fn build_buffered_response(
    status: StatusCode,
    upstream_headers: &HeaderMap,
    backend_name: &str,
    body: Bytes,
    close_conn: bool,
) -> http::Response<ProxyBody> {
    let mut builder = http::Response::builder().status(status);
    for (k, v) in upstream_headers {
        if !is_hop_header(k.as_str()) {
            builder = builder.header(k, v);
        }
    }
    if let Ok(hv) = HeaderValue::from_str(backend_name) {
        builder = builder.header(HeaderName::from_static("x-ds41-group"), hv);
    }
    builder = builder.header(http::header::CONTENT_LENGTH, body.len().to_string());
    if close_conn {
        builder = builder.header(http::header::CONNECTION, "close");
    }
    builder
        .body(full_body(body))
        .expect("valid buffered response")
}

/// Callback invoked once the streaming relay finishes (clean EOF, upstream cut, or client_gone).
pub type RelayFinalizeFn =
    Box<dyn FnOnce(RelayOutcome) + Send + 'static>;

#[derive(Debug, Clone)]
pub struct RelayOutcome {
    pub ttfb_ms: Option<f64>,
    pub duration_ms: f64,
    pub bytes_out: u64,
    pub was_cut: bool,
    pub client_gone: bool,
    pub tail: UsageTail,
}

/// Streaming `Body` wrapper driven by an upstream pump task.
/// Dropping `RelayBody` before EOF immediately signals `client_gone` to the pump task.
pub struct RelayBody {
    rx: mpsc::Receiver<Result<Frame<Bytes>, RelayCutError>>,
    bytes_delivered: Arc<AtomicU64>,
    client_dropped: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
    eos_reached: bool,
}

impl Body for RelayBody {
    type Data = Bytes;
    type Error = RelayCutError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.rx).poll_recv(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(d) = frame.data_ref() {
                    self.bytes_delivered
                        .fetch_add(d.len() as u64, Ordering::Relaxed);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.eos_reached = true;
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                self.eos_reached = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn size_hint(&self) -> SizeHint {
        // Leave upper bound as None so hyper HTTP/1.1 uses chunked transfer-encoding
        // and aborts cleanly without 0\r\n\r\n on RelayCutError.
        SizeHint::default()
    }
}

impl Drop for RelayBody {
    fn drop(&mut self) {
        if !self.eos_reached {
            self.client_dropped.store(true, Ordering::Release);
            self.rx.close();
            self.cancel_notify.notify_one();
        }
    }
}

/// Start streaming `upstream_body` to the client via a `RelayBody`.
/// The returned `ProxyBody` yields `Err(RelayCutError)` if upstream fails or truncates before
/// `expected_len`, and invokes `on_finish` before releasing upstream resources.
#[allow(clippy::too_many_arguments)]
pub fn start_streaming_relay(
    router: Arc<Router>,
    backend: BackendSpec,
    upstream_headers: &HeaderMap,
    mut upstream_body: Incoming,
    read_timeout: Duration,
    t0: f64,
    status: StatusCode,
    on_finish: RelayFinalizeFn,
) -> http::Response<ProxyBody> {
    let expected_len = upstream_headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    let is_stream = upstream_headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.to_ascii_lowercase().contains("text/event-stream"))
        .unwrap_or(false);

    let mut builder = http::Response::builder().status(status);
    for (k, v) in upstream_headers {
        if !is_hop_header(k.as_str()) {
            builder = builder.header(k, v);
        }
    }
    if let Ok(hv) = HeaderValue::from_str(&backend.name) {
        builder = builder.header(HeaderName::from_static("x-ds41-group"), hv);
    }

    if status == StatusCode::NO_CONTENT || status == StatusCode::NOT_MODIFIED {
        let outcome = RelayOutcome {
            ttfb_ms: Some((router.now() - t0) * 1000.0),
            duration_ms: (router.now() - t0) * 1000.0,
            bytes_out: 0,
            was_cut: false,
            client_gone: false,
            tail: UsageTail::new(is_stream),
        };
        on_finish(outcome);
        return builder.body(empty_body()).expect("valid empty response");
    }

    // Use small channel capacity so client disconnects back-pressure and bytes_delivered is tight.
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, RelayCutError>>(2);
    let bytes_delivered = Arc::new(AtomicU64::new(0));
    let client_dropped = Arc::new(AtomicBool::new(false));
    let cancel_notify = Arc::new(Notify::new());

    let bytes_delivered_c = Arc::clone(&bytes_delivered);
    let client_dropped_c = Arc::clone(&client_dropped);
    let cancel_notify_c = Arc::clone(&cancel_notify);

    tokio::spawn(async move {
        let mut tail = UsageTail::new(is_stream);
        let mut ttfb_ms: Option<f64> = None;
        let mut bytes_from_upstream: u64 = 0;
        let mut was_cut = false;
        let mut client_gone = false;

        loop {
            if client_dropped_c.load(Ordering::Acquire) {
                client_gone = true;
                break;
            }

            let next_frame = tokio::select! {
                biased;
                _ = cancel_notify_c.notified() => {
                    client_gone = true;
                    break;
                }
                res = tokio::time::timeout(read_timeout, upstream_body.frame()) => res,
            };

            match next_frame {
                Ok(Some(Ok(frame))) => {
                    if let Some(data) = frame.data_ref() {
                        if !data.is_empty() {
                            bytes_from_upstream += data.len() as u64;
                            if ttfb_ms.is_none() {
                                ttfb_ms = Some((router.now() - t0) * 1000.0);
                            }
                            tail.feed(data);
                            let send_res = tokio::select! {
                                biased;
                                _ = cancel_notify_c.notified() => Err(()),
                                res = tx.send(Ok(Frame::data(data.clone()))) => res.map_err(|_| ()),
                            };
                            if send_res.is_err() {
                                client_gone = true;
                                break;
                            }
                        }
                    } else if frame.is_trailers() {
                        // Ignore upstream trailers in HTTP/1.1 chunked relay.
                    }
                }
                Ok(Some(Err(_))) | Err(_) => {
                    was_cut = true;
                    router.cut(&backend.name);
                    let _ = tx.send(Err(RelayCutError)).await;
                    break;
                }
                Ok(None) => {
                    if let Some(cl) = expected_len {
                        if bytes_from_upstream < cl {
                            was_cut = true;
                            router.cut(&backend.name);
                            let _ = tx.send(Err(RelayCutError)).await;
                            break;
                        }
                    }
                    if ttfb_ms.is_none() {
                        ttfb_ms = Some((router.now() - t0) * 1000.0);
                    }
                    break;
                }
            }
        }

        drop(tx);
        // Yield once if client dropped isn't set so any buffered bytes in hyper are counted,
        // or use bytes_from_upstream when clean EOF (not client_gone).
        let bytes_out = if client_gone {
            bytes_delivered_c.load(Ordering::Relaxed)
        } else {
            bytes_from_upstream
        };
        let dur_ms = (router.now() - t0) * 1000.0;
        on_finish(RelayOutcome {
            ttfb_ms,
            duration_ms: dur_ms,
            bytes_out,
            was_cut,
            client_gone,
            tail,
        });
    });

    let relay_body = RelayBody {
        rx,
        bytes_delivered,
        client_dropped,
        cancel_notify,
        eos_reached: false,
    };
    let boxed: ProxyBody = BodyExt::boxed(relay_body);
    builder.body(boxed).expect("valid streaming response")
}

/// Build a structured request log entry matching `mlx_router/proxy.py:626-656`.
#[allow(clippy::too_many_arguments)]
pub fn build_log_entry(
    rid: &str,
    method: &str,
    client_ip: &str,
    ua: &str,
    ts_start: f64,
    ts_end: f64,
    ttfb_ms: Option<f64>,
    dur_ms: f64,
    status: Option<u16>,
    is_error: bool,
    cut: bool,
    client_gone: bool,
    bytes_in: u64,
    bytes_out: u64,
    path: &str,
    key_hash: Option<&str>,
    group: Option<&str>,
    moved_from: Option<&str>,
    inflight: &std::collections::BTreeMap<String, u64>,
    refused: bool,
    reason: Option<&str>,
    usage: Option<&Value>,
    mode: &str,
    n: u64,
    held_ms: u64,
    fetch_note: &str,
    fetch_ms: Option<f64>,
) -> Value {
    let (pt, ct, ctok) = extract_usage_counts(usage);
    let mut map = Map::new();
    map.insert("id".into(), Value::from(rid));
    map.insert("method".into(), Value::from(method));
    map.insert("client".into(), Value::from(client_ip));
    map.insert("ua".into(), Value::from(ua));
    map.insert("ts_start".into(), Value::from(ts_start));
    map.insert("ts_end".into(), Value::from(ts_end));
    map.insert("ttfb_ms".into(), ttfb_ms.map(Value::from).unwrap_or(Value::Null));
    map.insert("dur_ms".into(), Value::from(dur_ms));
    map.insert("status".into(), status.map(Value::from).unwrap_or(Value::Null));
    map.insert("error".into(), Value::from(is_error));
    map.insert("cut".into(), Value::from(cut));
    map.insert("client_gone".into(), Value::from(client_gone));
    map.insert("bytes_in".into(), Value::from(bytes_in));
    map.insert("bytes_out".into(), Value::from(bytes_out));
    map.insert("path".into(), Value::from(path));
    map.insert("key".into(), key_hash.map(Value::from).unwrap_or(Value::Null));
    map.insert("group".into(), group.map(Value::from).unwrap_or(Value::Null));
    map.insert("moved_from".into(), moved_from.map(Value::from).unwrap_or(Value::Null));
    map.insert("inflight".into(), serde_json::to_value(inflight).unwrap_or(Value::Null));
    map.insert("fetch".into(), Value::from(fetch_note));
    map.insert("fetch_ms".into(), fetch_ms.map(Value::from).unwrap_or(Value::Null));
    map.insert("mode".into(), Value::from(mode));
    map.insert("N".into(), Value::from(n));
    map.insert("held_ms".into(), Value::from(held_ms));
    if refused {
        map.insert("refused".into(), Value::from(true));
    }
    if let Some(r) = reason {
        map.insert("reason".into(), Value::from(r));
    }
    if usage.is_some() {
        map.insert("prompt_tokens".into(), pt.map(Value::from).unwrap_or(Value::Null));
        map.insert("cached_tokens".into(), ct.map(Value::from).unwrap_or(Value::Null));
        map.insert(
            "completion_tokens".into(),
            ctok.map(Value::from).unwrap_or(Value::Null),
        );
    }
    Value::Object(map)
}
