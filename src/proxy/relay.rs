//! Streaming HTTP/1.1 chunked relay with deliberate `cut` vs `client_gone`, usage extraction, and body buffering.

use std::collections::HashSet;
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
use http_body_util::{combinators::BoxBody, BodyExt, Empty, Full, Limited};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use serde_json::{Map, Value};
use tokio::sync::{mpsc, Notify};

use crate::router::{is_memory_refusal, Router};
use crate::types::BackendSpec;
use crate::util::round_dp;

use crate::feed::tail::extract_usage;
pub const USAGE_TAIL_BYTES: usize = 8192;
pub const USAGE_BODY_MAX_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BUFFERED_400_BYTES: usize = 4 * 1024 * 1024;
const MAX_SSE_SCAN_LINE_BYTES: usize = 65536;
pub const PIN_GROUP_HEADER: &str = "X-DS41-Pin-Group";
pub const SESSION_KEY_HEADER: &str = "X-Session-Key";
pub const SESSION_ID_HEADER: &str = "X-Session-Id";
pub const SWARM_ROOM_HEADER: &str = "X-Swarm-Room";
pub const SWARM_MEMBER_HEADER: &str = "X-Swarm-Member";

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
    "x-session-id",
    "x-swarm-room",
    "x-swarm",
    "x-swarm-member",
    "x-swarm-agent",
    "x-ds41-pin-group",
];

/// Returns true if `name` is in `HOP_HEADERS` (case-insensitive).
pub fn is_hop_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    HOP_HEADERS.iter().any(|&h| h == lower)
}

/// Extract lowercased header names nominated as hop-by-hop via RFC 9110 §7.6.1 `Connection:` headers.
pub fn connection_hop_headers(headers: &HeaderMap) -> HashSet<String> {
    let mut out = HashSet::new();
    for val in headers.get_all(http::header::CONNECTION) {
        if let Ok(s) = val.to_str() {
            for tok in s.split(',') {
                let name = tok.trim().to_ascii_lowercase();
                if !name.is_empty() {
                    out.insert(name);
                }
            }
        }
    }
    out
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
///
/// For streaming responses, also incrementally captures Anthropic `message_start` (`message.usage`)
/// and `message_delta` (`usage`) counts so long streams whose `message_start` rolls off the 8 KB
/// tail still report accurate `input_tokens`, `cache_read_input_tokens`, and `output_tokens`.
#[derive(Debug, Clone, Default)]
pub struct UsageTail {
    pub is_stream: bool,
    data: Option<Vec<u8>>,
    sse_line_buf: Vec<u8>,
    sse_line_overflow: bool,
    stream_usage: StreamUsage,
    stream_model: Option<String>,
    stream_refused: bool,
    first_token_seen: bool,
    first_token_lost: bool,
    stream_delta_chunks: u64,
}

/// Token counts seen so far in an SSE stream.
#[derive(Debug, Clone, Copy, Default)]
struct StreamUsage {
    input: Option<u64>,
    cached: Option<u64>,
    cache_creation: Option<u64>,
    output: Option<u64>,
    anthropic: bool,
}

fn details_cached(usage: &Map<String, Value>) -> Option<&Value> {
    ["prompt_tokens_details", "input_tokens_details"]
        .iter()
        .find_map(|k| usage.get(*k)?.get("cached_tokens"))
}

fn first_count(usage: &Map<String, Value>, keys: &[&str]) -> Option<u64> {
    keys.iter().find_map(|k| usage.get(*k))?.as_u64()
}

impl StreamUsage {
    fn absorb(&mut self, event: &Map<String, Value>) {
        let set = |slot: &mut Option<u64>, seen: Option<u64>| *slot = seen.or(*slot);
        let message_usage = event.get("message").and_then(|m| m.get("usage"));
        if let Some(u) = message_usage.and_then(Value::as_object) {
            self.anthropic = true;
            set(&mut self.input, first_count(u, &["input_tokens"]));
            set(
                &mut self.cached,
                first_count(u, &["cache_read_input_tokens"]),
            );
            set(
                &mut self.cache_creation,
                first_count(u, &["cache_creation_input_tokens"]),
            );
            set(&mut self.output, first_count(u, &["output_tokens"]));
        }
        let usage = event
            .get("usage")
            .or_else(|| event.get("response").and_then(|r| r.get("usage")));
        let Some(u) = usage.and_then(Value::as_object) else {
            return;
        };
        if u.contains_key("cache_read_input_tokens")
            || u.contains_key("cache_creation_input_tokens")
        {
            self.anthropic = true;
        } else if u.contains_key("prompt_tokens")
            || u.contains_key("prompt_tokens_details")
            || u.contains_key("input_tokens_details")
        {
            self.anthropic = false;
        }
        set(
            &mut self.input,
            first_count(u, &["input_tokens", "prompt_tokens"]),
        );
        let cached = u
            .get("cache_read_input_tokens")
            .or_else(|| details_cached(u));
        set(&mut self.cached, cached.and_then(Value::as_u64));
        set(
            &mut self.cache_creation,
            first_count(u, &["cache_creation_input_tokens"]),
        );
        set(
            &mut self.output,
            first_count(u, &["output_tokens", "completion_tokens"]),
        );
    }
}

/// The payload of an SSE `data:` line, unless it is empty or `[DONE]`.
fn sse_payload(line: &[u8]) -> Option<&str> {
    let rest = line.strip_suffix(b"\r").unwrap_or(line);
    let payload = std::str::from_utf8(rest.strip_prefix(b"data:")?)
        .ok()?
        .trim();
    (!payload.is_empty() && payload != "[DONE]").then_some(payload)
}

fn clean_model<'a>(names: impl IntoIterator<Item = Option<&'a Value>>) -> Option<String> {
    let name = names.into_iter().flatten().find_map(Value::as_str)?.trim();
    (!name.is_empty()).then(|| name.chars().take(128).collect())
}

fn any_non_empty(obj: Option<&Value>, keys: &[&str]) -> bool {
    keys.iter().any(|k| {
        obj.and_then(|o| o.get(*k))
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
    })
}

fn sse_has_token_delta(obj: &Map<String, Value>) -> bool {
    let typed = match obj.get("type").and_then(Value::as_str).unwrap_or("") {
        "content_block_delta" => {
            any_non_empty(obj.get("delta"), &["text", "thinking", "partial_json"])
        }
        "response.output_text.delta"
        | "response.reasoning_text.delta"
        | "response.reasoning_summary_text.delta"
        | "response.function_call_arguments.delta" => obj
            .get("delta")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty()),
        _ => false,
    };
    let choice_has_token = |choice: &Value| {
        let delta = choice.get("delta");
        let calls = delta
            .and_then(|d| d.get("tool_calls"))
            .and_then(Value::as_array);
        any_non_empty(Some(choice), &["text"])
            || any_non_empty(delta, &["content", "reasoning_content", "reasoning"])
            || calls
                .into_iter()
                .flatten()
                .any(|call| any_non_empty(call.get("function"), &["name", "arguments"]))
    };
    let choices = obj.get("choices").and_then(Value::as_array);
    typed || choices.into_iter().flatten().any(choice_has_token)
}

impl UsageTail {
    pub fn new(is_stream: bool) -> Self {
        Self {
            is_stream,
            data: Some(Vec::new()),
            ..Self::default()
        }
    }

    pub fn has_first_token(&self) -> bool {
        self.first_token_seen && !self.first_token_lost
    }

    /// Best-effort live generated token count while streaming: prefers explicit
    /// `usage.output_tokens`/`completion_tokens` when reported mid-stream,
    /// otherwise falls back to the number of token-carrying SSE delta chunks.
    pub fn live_generated_tokens(&self) -> u64 {
        self.stream_usage
            .output
            .filter(|&v| v > 0)
            .unwrap_or(self.stream_delta_chunks)
    }

    /// Best-effort live total prompt tokens when reported early in the stream
    /// (e.g., Anthropic `message_start` usage).
    pub fn live_prompt_tokens(&self) -> Option<u64> {
        let u = &self.stream_usage;
        if !u.anthropic {
            return u.input;
        }
        [u.input, u.cached, u.cache_creation]
            .into_iter()
            .flatten()
            .reduce(u64::saturating_add)
    }

    /// Best-effort live cached prompt tokens when reported early in the stream.
    pub fn live_cached_tokens(&self) -> Option<u64> {
        self.stream_usage.cached
    }

    pub fn flush_sse_line(&mut self) {
        if self.is_stream && !self.sse_line_overflow && !self.sse_line_buf.is_empty() {
            let line = std::mem::take(&mut self.sse_line_buf);
            self.inspect_sse_line(&line);
        } else {
            self.sse_line_buf.clear();
        }
        self.sse_line_overflow = false;
    }

    fn inspect_sse_line(&mut self, line: &[u8]) {
        let Some(payload) = sse_payload(line) else {
            return;
        };
        let trimmed = line.strip_suffix(b"\r").unwrap_or(line);
        if !self.stream_refused && is_memory_refusal(trimmed, true) {
            self.stream_refused = true;
        }
        // Only JSON-parse SSE lines that can carry a token delta, model name, or usage.
        let need_token = !self.first_token_seen && !self.first_token_lost;
        let need_model = self.stream_model.is_none() && payload.contains("\"model\"");
        let has_usage = payload.contains("\"usage\"");
        let may_have_delta = [
            "\"delta\"",
            "\"content\"",
            "\"text\"",
            "\"reasoning",
            "\"tool_calls\"",
        ]
        .iter()
        .any(|marker| payload.contains(marker));
        if !need_token && !need_model && !has_usage && !may_have_delta {
            return;
        }
        let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(payload) else {
            return;
        };
        if need_model {
            self.stream_model = clean_model([
                obj.get("model"),
                obj.get("message").and_then(|m| m.get("model")),
                obj.get("response").and_then(|r| r.get("model")),
            ]);
        }
        if (need_token || may_have_delta) && sse_has_token_delta(&obj) {
            self.stream_delta_chunks = self.stream_delta_chunks.saturating_add(1);
            if need_token {
                self.first_token_seen = true;
            }
        }
        if has_usage {
            self.stream_usage.absorb(&obj);
        }
    }

    pub fn feed(&mut self, chunk: &[u8]) {
        if self.is_stream {
            for &b in chunk {
                if b == b'\n' {
                    self.flush_sse_line();
                } else if !self.sse_line_overflow {
                    if self.sse_line_buf.len() < MAX_SSE_SCAN_LINE_BYTES {
                        self.sse_line_buf.push(b);
                    } else {
                        self.sse_line_buf.clear();
                        self.sse_line_overflow = true;
                        if !self.first_token_seen {
                            self.first_token_lost = true;
                        }
                    }
                }
            }
        }

        let Some(buf) = self.data.as_mut() else {
            return;
        };
        buf.extend_from_slice(chunk);
        if self.is_stream {
            let excess = buf.len().saturating_sub(USAGE_TAIL_BYTES);
            if excess > 0 {
                buf.drain(..excess);
            }
        } else if buf.len() > USAGE_BODY_MAX_BYTES {
            self.data = None;
        }
    }

    pub fn usage(&self) -> Option<Value> {
        let buf = self.data.as_ref()?;
        let base = extract_usage(buf, Some(self.is_stream));
        if !self.is_stream {
            return base;
        }

        // Also inspect any trailing unterminated SSE line.
        let mut seen = self.stream_usage;
        let trailing = sse_payload(&self.sse_line_buf).filter(|_| !self.sse_line_overflow);
        if let Some(Ok(Value::Object(obj))) = trailing.map(serde_json::from_str::<Value>) {
            seen.absorb(&obj);
        }
        if [seen.input, seen.cached, seen.cache_creation, seen.output] == [None; 4] {
            return base;
        }

        let mut merged = match base {
            Some(Value::Object(map)) => map,
            _ => Map::new(),
        };
        if !merged.contains_key("prompt_tokens") && !merged.contains_key("input_tokens") {
            if let Some(v) = seen.input {
                merged.insert("input_tokens".into(), v.into());
            }
        }
        if details_cached(&merged).is_none() && !merged.contains_key("cache_read_input_tokens") {
            if let Some(v) = seen.cached {
                if seen.anthropic {
                    merged.insert("cache_read_input_tokens".into(), v.into());
                } else {
                    let details = serde_json::json!({ "cached_tokens": v });
                    merged.insert("input_tokens_details".into(), details);
                }
            }
        }
        if seen.anthropic && !merged.contains_key("cache_creation_input_tokens") {
            if let Some(v) = seen.cache_creation {
                merged.insert("cache_creation_input_tokens".into(), v.into());
            }
        }
        if !merged.contains_key("completion_tokens") && !merged.contains_key("output_tokens") {
            if let Some(v) = seen.output {
                merged.insert("output_tokens".into(), v.into());
            }
        }
        (!merged.is_empty()).then_some(Value::Object(merged))
    }

    pub fn response_model(&self) -> Option<String> {
        if let Some(m) = &self.stream_model {
            return Some(m.clone());
        }
        if self.is_stream {
            return None;
        }
        let body = serde_json::from_slice::<Value>(self.data.as_deref()?).ok()?;
        clean_model([body.get("model")])
    }

    pub fn has_refusal(&self) -> bool {
        if self.stream_refused {
            return true;
        }
        if self.is_stream && !self.sse_line_overflow && !self.sse_line_buf.is_empty() {
            let trimmed = self
                .sse_line_buf
                .strip_suffix(b"\r")
                .unwrap_or(&self.sse_line_buf);
            if is_memory_refusal(trimmed, true) {
                return true;
            }
        }
        self.data
            .as_deref()
            .is_some_and(|buf| is_memory_refusal(buf, self.is_stream))
    }
}

/// Extract `(prompt_tokens, cached_tokens, completion_tokens)` from an optional `usage` object
/// (supports both OpenAI `prompt_tokens`/`completion_tokens` and Anthropic `input_tokens`/`output_tokens`).
pub fn extract_usage_counts(usage: Option<&Value>) -> (Option<u64>, Option<u64>, Option<u64>) {
    let Some(Value::Object(u)) = usage else {
        return (None, None, None);
    };
    let cached = details_cached(u).or_else(|| u.get("cache_read_input_tokens"));
    (
        first_count(u, &["prompt_tokens", "input_tokens"]),
        cached.and_then(Value::as_u64),
        first_count(u, &["completion_tokens", "output_tokens"]),
    )
}

/// Extract normalized `(total_prompt_tokens, cached_tokens, completion_tokens)` for analytics.
/// For Anthropic `/v1/messages` usage objects (`input_tokens` without `prompt_tokens`, paired with
/// `cache_read_input_tokens` and/or `cache_creation_input_tokens`), Anthropic reports `input_tokens`
/// excluding cache read and cache creation tokens, so we sum all three into `total_prompt_tokens`.
pub fn extract_normalized_usage_counts(
    path: &str,
    usage: Option<&Value>,
) -> (Option<u64>, Option<u64>, Option<u64>) {
    let Some(Value::Object(u)) = usage else {
        return (None, None, None);
    };
    let (raw_pt, ct, ctok) = extract_usage_counts(usage);
    let is_anthropic_shape = !u.contains_key("prompt_tokens")
        && !u.contains_key("input_tokens_details")
        && (u.contains_key("cache_read_input_tokens")
            || u.contains_key("cache_creation_input_tokens")
            || path == "/v1/messages");
    if !is_anthropic_shape {
        return (raw_pt, ct, ctok);
    }
    let total = [
        "input_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
    ]
    .iter()
    .filter_map(|k| u.get(*k)?.as_u64())
    .reduce(u64::saturating_add);
    (total.or(raw_pt), ct, ctok)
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
    Complete { headers: HeaderMap, body: Bytes },
    Truncated,
}

pub(super) fn content_length(headers: &HeaderMap) -> Option<u64> {
    let value = headers.get(http::header::CONTENT_LENGTH)?;
    value.to_str().ok()?.trim().parse().ok()
}

/// Read a full `400` response body from upstream with `read_timeout` and `MAX_BUFFERED_400_BYTES` cap.
/// Returns `Buffered400::Truncated` if reading fails, exceeds the size cap, or fewer bytes arrive than `Content-Length`.
pub async fn read_buffered_400(
    headers: HeaderMap,
    body: Incoming,
    read_timeout: Duration,
) -> Buffered400 {
    let expected_len = content_length(&headers);
    if expected_len.is_some_and(|cl| cl > MAX_BUFFERED_400_BYTES as u64) {
        return Buffered400::Truncated;
    }
    if read_timeout.is_zero() {
        return Buffered400::Truncated;
    }
    let collect = Limited::new(body, MAX_BUFFERED_400_BYTES).collect();
    let Ok(Ok(collected)) =
        tokio::time::timeout_at(crate::util::safe_tokio_deadline(read_timeout), collect).await
    else {
        return Buffered400::Truncated;
    };
    let body = collected.to_bytes();
    if expected_len.is_some_and(|cl| (body.len() as u64) < cl) {
        return Buffered400::Truncated;
    }
    Buffered400::Complete { headers, body }
}

/// Upstream response headers minus hop-by-hop ones (including dynamic RFC 9110 `Connection:`
/// tokens and upstream `X-DS41-Group`), stamped with the serving `X-DS41-Group`.
fn relayed_response(
    status: StatusCode,
    upstream_headers: &HeaderMap,
    backend_name: &str,
) -> http::response::Builder {
    let conn_hops = connection_hop_headers(upstream_headers);
    let mut builder = http::Response::builder().status(status);
    for (k, v) in upstream_headers {
        let name = k.as_str();
        if !is_hop_header(name) && !conn_hops.contains(name) && name != "x-ds41-group" {
            builder = builder.header(k, v);
        }
    }
    if let Ok(hv) = HeaderValue::from_str(backend_name) {
        builder = builder.header(HeaderName::from_static("x-ds41-group"), hv);
    }
    builder
}

/// Build an HTTP response from upstream buffered headers + body.
pub fn build_buffered_response(
    status: StatusCode,
    upstream_headers: &HeaderMap,
    backend_name: &str,
    body: Bytes,
    close_conn: bool,
) -> http::Response<ProxyBody> {
    let mut builder = relayed_response(status, upstream_headers, backend_name)
        .header(http::header::CONTENT_LENGTH, body.len());
    if close_conn {
        builder = builder.header(http::header::CONNECTION, "close");
    }
    builder
        .body(full_body(body))
        .expect("valid buffered response")
}

/// Callback invoked once the streaming relay finishes (clean EOF, upstream cut, or client_gone).
pub type RelayFinalizeFn = Box<dyn FnOnce(RelayOutcome) + Send + 'static>;

/// Live streaming progress snapshot emitted on phase transitions and throttled ticks.
#[derive(Debug, Clone)]
pub struct RelayProgress {
    pub phase: &'static str,
    pub ttft_ms: Option<f64>,
    pub generated_tokens: u64,
    pub decode_tps: Option<f64>,
    pub bytes_out: u64,
    pub prompt_tokens: Option<u64>,
    pub cached_tokens: Option<u64>,
    pub model: Option<String>,
}

/// Callback invoked periodically while a streaming relay is active.
pub type RelayProgressFn = Box<dyn FnMut(RelayProgress) + Send + 'static>;

#[derive(Debug, Clone)]
pub struct RelayOutcome {
    pub ttfb_ms: Option<f64>,
    pub ttft_ms: Option<f64>,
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
    cut_flag: Arc<AtomicBool>,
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
                if self.cut_flag.load(Ordering::Acquire) {
                    Poll::Ready(Some(Err(RelayCutError)))
                } else {
                    Poll::Ready(None)
                }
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

/// Start streaming `upstream_body` to the client via a `RelayBody`, with optional live progress.
/// The returned `ProxyBody` yields `Err(RelayCutError)` if upstream fails or truncates before
/// `expected_len`, and invokes `on_finish` before releasing upstream resources.
#[allow(clippy::too_many_arguments)]
pub fn start_streaming_relay_with_progress(
    router: Arc<Router>,
    backend: BackendSpec,
    upstream_headers: &HeaderMap,
    mut upstream_body: Incoming,
    upstream_conn: Option<tokio::task::JoinHandle<()>>,
    read_timeout: Duration,
    t0: f64,
    status: StatusCode,
    is_head: bool,
    mut on_progress: Option<RelayProgressFn>,
    on_finish: RelayFinalizeFn,
) -> http::Response<ProxyBody> {
    let expected_len = content_length(upstream_headers);

    let is_stream = upstream_headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.to_ascii_lowercase().contains("text/event-stream"))
        .unwrap_or(false);

    let mut builder = relayed_response(status, upstream_headers, &backend.name);
    if is_head {
        if let Some(cl) = upstream_headers.get(http::header::CONTENT_LENGTH) {
            builder = builder.header(http::header::CONTENT_LENGTH, cl);
        }
    }

    if is_head
        || status == StatusCode::NO_CONTENT
        || status == StatusCode::NOT_MODIFIED
        || status.is_informational()
    {
        if let Some(h) = upstream_conn {
            h.abort();
        }
        let outcome = RelayOutcome {
            ttfb_ms: Some((router.now() - t0) * 1000.0),
            ttft_ms: None,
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
    let cut_flag = Arc::new(AtomicBool::new(false));
    let cancel_notify = Arc::new(Notify::new());

    let bytes_delivered_c = Arc::clone(&bytes_delivered);
    let client_dropped_c = Arc::clone(&client_dropped);
    let cut_flag_c = Arc::clone(&cut_flag);
    let cancel_notify_c = Arc::clone(&cancel_notify);

    tokio::spawn(async move {
        let mut tail = UsageTail::new(is_stream);
        let mut ttfb_ms: Option<f64> = None;
        let mut ttft_ms: Option<f64> = None;
        let mut bytes_from_upstream: u64 = 0;
        let mut was_cut = false;
        let mut client_gone = false;
        let mut last_progress_at: f64 = 0.0;
        let mut last_progress_phase: &str = "";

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
                    // Upstream trailers are ignored in the HTTP/1.1 chunked relay.
                    let Some(data) = frame.data_ref().filter(|d| !d.is_empty()) else {
                        continue;
                    };
                    bytes_from_upstream += data.len() as u64;
                    let now = router.now();
                    if ttfb_ms.is_none() {
                        ttfb_ms = Some((now - t0) * 1000.0);
                    }
                    tail.feed(data);
                    if is_stream && ttft_ms.is_none() && tail.has_first_token() {
                        ttft_ms = Some((now - t0) * 1000.0);
                    }
                    if let Some(cb) = on_progress.as_mut() {
                        let phase = if ttft_ms.is_some() {
                            "generating"
                        } else {
                            "prefilling"
                        };
                        if phase != last_progress_phase || (now - last_progress_at) >= 0.25 {
                            let gen_toks = tail.live_generated_tokens();
                            let decode_tps = ttft_ms
                                .map(|ttft| (now - t0) - (ttft / 1000.0))
                                .filter(|&dec_s| gen_toks >= 2 && dec_s >= 0.1)
                                .map(|dec_s| round_dp(gen_toks as f64 / dec_s, 1));
                            cb(RelayProgress {
                                phase,
                                ttft_ms,
                                generated_tokens: gen_toks,
                                decode_tps,
                                bytes_out: bytes_from_upstream,
                                prompt_tokens: tail.live_prompt_tokens(),
                                cached_tokens: tail.live_cached_tokens(),
                                model: tail.response_model(),
                            });
                            last_progress_at = now;
                            last_progress_phase = phase;
                        }
                    }
                    let send = tx.send(Ok(Frame::data(data.clone())));
                    // `Ok(false)`: the client is gone. `Err`: it stalled past `read_timeout`.
                    let sent = tokio::select! {
                        biased;
                        _ = cancel_notify_c.notified() => Ok(false),
                        res = tokio::time::timeout(read_timeout, send) => res.map(|r| r.is_ok()),
                    };
                    match sent {
                        Ok(true) => {}
                        Ok(false) => {
                            client_gone = true;
                            break;
                        }
                        Err(_) => {
                            // Stalled slow-reader client: mark cut_flag so RelayBody never emits
                            // a false clean EOF if the client resumes later, and release guards now.
                            cut_flag_c.store(true, Ordering::Release);
                            client_gone = true;
                            break;
                        }
                    }
                }
                Ok(Some(Err(_))) | Err(_) => {
                    was_cut = true;
                    break;
                }
                Ok(None) => {
                    if expected_len.is_some_and(|cl| bytes_from_upstream < cl) {
                        was_cut = true;
                        break;
                    }
                    if is_stream && ttft_ms.is_none() {
                        tail.flush_sse_line();
                        if tail.has_first_token() {
                            ttft_ms = Some((router.now() - t0) * 1000.0);
                        }
                    }
                    if ttfb_ms.is_none() {
                        ttfb_ms = Some((router.now() - t0) * 1000.0);
                    }
                    break;
                }
            }
        }

        if was_cut {
            router.cut(&backend.name);
            cut_flag_c.store(true, Ordering::Release);
            let cut_send_wait = read_timeout.min(Duration::from_secs(2));
            tokio::select! {
                biased;
                _ = cancel_notify_c.notified() => {}
                _ = tokio::time::timeout(cut_send_wait, tx.send(Err(RelayCutError))) => {}
            }
        }
        drop(upstream_body);
        if client_gone || was_cut {
            if let Some(h) = upstream_conn {
                h.abort();
            }
        }
        // Run on_finish BEFORE dropping tx so committed branch checkpoints, prompt credit,
        // and updated demand are visible with happens-before ordering before the client sees EOF.
        let bytes_out = if client_gone {
            bytes_delivered_c.load(Ordering::Relaxed)
        } else {
            bytes_from_upstream
        };
        let dur_ms = (router.now() - t0) * 1000.0;
        on_finish(RelayOutcome {
            ttfb_ms,
            ttft_ms,
            duration_ms: dur_ms,
            bytes_out,
            was_cut,
            client_gone,
            tail,
        });
        drop(tx);
    });

    let relay_body = RelayBody {
        rx,
        bytes_delivered,
        client_dropped,
        cut_flag,
        cancel_notify,
        eos_reached: false,
    };
    let boxed: ProxyBody = BodyExt::boxed(relay_body);
    builder.body(boxed).expect("valid streaming response")
}

/// Optional request identity metadata extracted from headers and JSON body for stats attribution.
#[derive(Debug, Clone, Default)]
pub struct RequestMeta {
    pub model: Option<String>,
    pub swarm: Option<String>,
    pub member: Option<String>,
    pub session_id: Option<String>,
    pub repo: Option<String>,
    pub conv_title: Option<String>,
    pub turns: Option<u32>,
}

const REPO_CATEGORY_DIRS: &[&str] = &[
    "oss",
    "forks",
    "work",
    "personal",
    "repos",
    "projects",
    "clients",
    "archive",
    "experiments",
    "rush",
];

const REPO_STOP_DIRS: &[&str] = &[
    ".claude",
    ".scratch",
    ".git",
    "src",
    "tests",
    "packages",
    "apps",
    "build",
    "dist",
    "target",
    "node_modules",
    "worktrees",
];

const SKIP_XML_BLOCKS: &[&str] = &[
    "system-reminder",
    "environment_context",
    "user_information",
    "additional_metadata",
    "context",
    "attached_files",
    "ide_opened_file",
    "ide_selection",
    "instructions",
    "claude_md",
    "agents_md",
    "skills",
    "rules",
    "user_rules",
    "system_instruction",
];

fn is_valid_repo_name(s: &str) -> bool {
    let t = s.trim();
    if t.len() < 2 || t.len() > 48 || t.starts_with('.') {
        return false;
    }
    if matches!(
        t.to_ascii_lowercase().as_str(),
        "users"
            | "home"
            | "tmp"
            | "var"
            | "opt"
            | "private"
            | "etc"
            | "usr"
            | "bin"
            | "git"
            | "root"
    ) {
        return false;
    }
    if t.chars().all(|c| c.is_ascii_digit()) {
        return false;
    }
    t.chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

fn repo_from_path(raw: &str) -> Option<String> {
    let cleaned = raw
        .trim()
        .trim_matches(|c: char| {
            matches!(
                c,
                '"' | '\'' | '`' | '(' | ')' | '[' | ']' | ',' | ';' | ':' | '.'
            )
        })
        .trim_end_matches('/');
    if !cleaned.starts_with('/') {
        return None;
    }
    let segs: Vec<&str> = cleaned.split('/').filter(|s| !s.is_empty()).collect();
    if let Some(git_idx) = segs.iter().position(|&s| s.eq_ignore_ascii_case("git")) {
        let mut idx = git_idx + 1;
        if idx + 1 < segs.len()
            && REPO_CATEGORY_DIRS
                .iter()
                .any(|&cat| cat.eq_ignore_ascii_case(segs[idx]))
            && !REPO_STOP_DIRS
                .iter()
                .any(|&stop| stop.eq_ignore_ascii_case(segs[idx + 1]))
        {
            idx += 1;
        }
        if idx < segs.len() {
            let cand = segs[idx].trim_end_matches(".git");
            if is_valid_repo_name(cand) {
                return Some(cand.to_string());
            }
        }
    }
    // Fallback for explicit cwd labels outside ~/git: take deepest non-stop directory segment
    let mut best: Option<&str> = None;
    for &seg in &segs {
        if REPO_STOP_DIRS
            .iter()
            .any(|&stop| stop.eq_ignore_ascii_case(seg))
        {
            break;
        }
        let cand = seg.trim_end_matches(".git");
        if is_valid_repo_name(cand) {
            best = Some(cand);
        }
    }
    best.map(str::to_string)
}

const MAX_REPO_SCAN_BYTES: usize = 262_144;

const CWD_LABELS: &[&str] = &[
    "working directory:",
    "current directory:",
    "cwd:",
    "workspace:",
    "workspace root:",
    "active workspaces:",
    "project root:",
    "project directory:",
    "<cwd>",
];

fn find_cwd_label_end(lower: &str) -> Option<usize> {
    CWD_LABELS
        .iter()
        .filter_map(|label| lower.find(label).map(|pos| (pos, pos + label.len())))
        .min_by_key(|&(pos, _)| pos)
        .map(|(_, end)| end)
}

fn scan_path_token(s: &str) -> Option<&str> {
    let start = s.find('/')?;
    let rest = &s[start..];
    let end = rest
        .find(|c: char| {
            c.is_whitespace()
                || matches!(
                    c,
                    '"' | '\'' | '`' | ')' | ']' | '>' | '<' | ',' | ';' | '#'
                )
        })
        .unwrap_or(rest.len());
    if end > 1 {
        Some(&rest[..end])
    } else {
        None
    }
}

fn slice_to_max_bytes(text: &str, max_bytes: usize) -> &str {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn repo_in_line(line: &str) -> Option<String> {
    scan_path_token(line).and_then(repo_from_path)
}

fn extract_explicit_repo_from_text(text: &str) -> Option<String> {
    let slice = slice_to_max_bytes(text, MAX_REPO_SCAN_BYTES);
    let mut lines = slice.lines().peekable();
    while let Some(line) = lines.next() {
        let lower = line.to_ascii_lowercase();
        let Some(label_end) = find_cwd_label_end(&lower) else {
            continue;
        };
        if let Some(repo) = repo_in_line(&line[label_end..]) {
            return Some(repo);
        }
        // Handle multi-line headers such as:
        // Active Workspaces:
        // - /Users/samuelreed/git/oss/mlx-router
        for _ in 0..3 {
            let Some(next) = lines.peek().map(|l| l.trim()) else {
                break;
            };
            if !(next.is_empty() || next.starts_with(['-', '*', '/'])) {
                break;
            }
            if let Some(repo) = lines.next().and_then(repo_in_line) {
                return Some(repo);
            }
        }
    }
    None
}

fn extract_git_path_repo_from_text(text: &str) -> Option<String> {
    let slice = slice_to_max_bytes(text, MAX_REPO_SCAN_BYTES);
    slice.match_indices("/git/").find_map(|(pos, _)| {
        let line_start = slice[..pos].rfind('\n').map_or(0, |i| i + 1);
        scan_path_token(&slice[line_start..])
            .filter(|tok| tok.contains("/git/"))
            .and_then(repo_from_path)
    })
}

#[cfg(test)]
fn extract_repo_from_text(text: &str) -> Option<String> {
    extract_explicit_repo_from_text(text).or_else(|| extract_git_path_repo_from_text(text))
}

/// The plain text of a message `content`: the string itself, or an array's text blocks
/// (tool and image blocks skipped).
fn content_texts(val: &Value) -> impl Iterator<Item = &str> {
    let blocks = val.as_array().into_iter().flatten().filter_map(|item| {
        let kind = item.get("type").and_then(Value::as_str);
        match kind {
            Some("tool_result" | "tool_use" | "image" | "image_url") => None,
            _ => item.as_str().or_else(|| item.get("text")?.as_str()),
        }
    });
    val.as_str().into_iter().chain(blocks)
}

fn find_repo_in_value(
    val: &Value,
    extractor: fn(&str) -> Option<String>,
    budget: &mut usize,
) -> Option<String> {
    for text in content_texts(val) {
        if *budget == 0 {
            break;
        }
        let slice = slice_to_max_bytes(text, *budget);
        *budget -= slice.len();
        if let Some(repo) = extractor(slice) {
            return Some(repo);
        }
    }
    None
}

fn strip_xml_metadata_blocks(raw: &str) -> String {
    // Unwrap <USER_REQUEST>...</USER_REQUEST> when present so the inner user request wins
    if let Some((_, rest)) = raw.split_once("<USER_REQUEST>") {
        if let Some((inner, _)) = rest.split_once("</USER_REQUEST>") {
            return inner.to_string();
        }
    }
    let mut out = raw.to_string();
    let mut lower = raw.to_ascii_lowercase();
    for &tag in SKIP_XML_BLOCKS {
        let open_pat = format!("<{tag}");
        let close_pat = format!("</{tag}>");
        while let Some(s) = lower.find(&open_pat) {
            // Ensure tag boundary (space, '>', or '/')
            let after = s + open_pat.len();
            if let Some(next_ch) = lower[after..].chars().next() {
                if !matches!(next_ch, '>' | ' ' | '\t' | '\n' | '/') {
                    break;
                }
            }
            if let Some(rel_e) = lower[after..].find(&close_pat) {
                let end = after + rel_e + close_pat.len();
                out.replace_range(s..end, " ");
                lower.replace_range(s..end, " ");
            } else {
                // Unclosed metadata block: drop from tag start to end
                out.truncate(s);
                lower.truncate(s);
            }
        }
    }
    out
}

fn clean_title_snippet(raw: &str, max_chars: usize) -> Option<String> {
    let stripped = strip_xml_metadata_blocks(raw);
    let mut collapsed = String::with_capacity(stripped.len().min(max_chars + 16));
    let mut prev_ws = true;
    for ch in stripped.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !prev_ws {
                collapsed.push(' ');
                prev_ws = true;
            }
        } else {
            collapsed.push(ch);
            prev_ws = false;
        }
        if collapsed.len() >= max_chars * 4 {
            break;
        }
    }
    let trimmed = collapsed
        .trim()
        .trim_start_matches(['#', '>', '-', '*', ' '])
        .trim();
    if trimmed.is_empty() {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("[request interrupted")
        || lower.starts_with("current tab title:")
        || lower == "warmup"
    {
        return None;
    }
    let chars: Vec<char> = trimmed.chars().collect();
    if chars.len() <= max_chars {
        return Some(trimmed.to_string());
    }
    let mut cut = max_chars.saturating_sub(1);
    while cut > max_chars / 2 && !chars[cut].is_whitespace() {
        cut -= 1;
    }
    if cut <= max_chars / 2 {
        cut = max_chars.saturating_sub(1);
    }
    let snippet: String = chars[..cut].iter().collect();
    Some(format!("{}…", snippet.trim_end()))
}

fn collect_content_text(val: &Value, max_bytes: usize) -> String {
    let mut buf = String::new();
    for text in content_texts(val) {
        if buf.len() >= max_bytes {
            break;
        }
        if !buf.is_empty() {
            buf.push('\n');
        }
        buf.push_str(slice_to_max_bytes(
            text,
            max_bytes.saturating_sub(buf.len()),
        ));
    }
    buf
}

fn role_of(message: &Value) -> &str {
    message.get("role").and_then(Value::as_str).unwrap_or("")
}

fn find_repo_in_context(
    obj: &Map<String, Value>,
    msgs: &[Value],
    extractor: fn(&str) -> Option<String>,
) -> Option<String> {
    let mut budget = MAX_REPO_SCAN_BYTES;
    let system = msgs
        .iter()
        .filter(|m| matches!(role_of(m), "system" | "developer"));
    let early_user = msgs.iter().filter(|m| role_of(m) == "user").take(4);
    let contents = system.chain(early_user).filter_map(|m| m.get("content"));
    obj.get("system")
        .into_iter()
        .chain(contents)
        .find_map(|c| find_repo_in_value(c, extractor, &mut budget))
}

fn extract_conv_context(obj: &Map<String, Value>) -> (Option<String>, Option<String>, Option<u32>) {
    let msgs = obj
        .get("messages")
        .or_else(|| obj.get("input"))
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    let turns = (!msgs.is_empty()).then_some(msgs.len() as u32);

    // Pass 1: explicit workspace/cwd headers across system, developer, and early user turns
    // before falling back to any /git/ path (which can match global skills like aim-configs).
    let repo = find_repo_in_context(obj, msgs, extract_explicit_repo_from_text)
        .or_else(|| find_repo_in_context(obj, msgs, extract_git_path_repo_from_text));

    let conv_title = msgs
        .iter()
        .filter(|m| role_of(m) == "user")
        .filter_map(|m| m.get("content"))
        .find_map(|c| clean_title_snippet(&collect_content_text(c, 8192), 84));

    (repo, conv_title, turns)
}

fn clean_meta_str(raw: Option<&str>, max_chars: usize) -> Option<String> {
    let cleaned: String = raw?
        .trim()
        .chars()
        .filter(|c| !c.is_control())
        .take(max_chars)
        .collect();
    (!cleaned.is_empty()).then_some(cleaned)
}

fn header_str<'a>(headers: &'a HeaderMap, names: &[&str]) -> Option<&'a str> {
    names
        .iter()
        .filter_map(|&name| headers.get(name)?.to_str().ok())
        .find(|v| !v.trim().is_empty())
}

/// The first of `keys` present in `obj`, if it is a string.
fn first_str<'a>(obj: Option<&'a Map<String, Value>>, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|k| obj?.get(*k))?.as_str()
}

/// Extract `(model, swarm, member, session_id)` from request headers and decoded JSON body.
pub fn extract_request_meta(
    headers: &HeaderMap,
    decoded_req: Option<&Value>,
    key_hash: Option<&str>,
) -> RequestMeta {
    let obj = decoded_req.and_then(Value::as_object);
    let meta = obj
        .and_then(|o| o.get("metadata"))
        .and_then(Value::as_object);

    let model = clean_meta_str(first_str(obj, &["model"]), 128);
    let swarm = header_str(headers, &[SWARM_ROOM_HEADER, "x-swarm"])
        .or_else(|| first_str(meta, &["swarm", "swarm_room"]));
    let member = header_str(headers, &[SWARM_MEMBER_HEADER, "x-swarm-agent"])
        .or_else(|| first_str(meta, &["swarm_member", "member"]));
    let session_id = header_str(headers, &[SESSION_ID_HEADER, SESSION_KEY_HEADER])
        .or_else(|| first_str(meta, &["session_id", "user_id"]))
        .or_else(|| first_str(obj, &["prompt_cache_key", "user"]))
        .or(key_hash);
    let (repo, conv_title, turns) = obj.map(extract_conv_context).unwrap_or_default();

    RequestMeta {
        model,
        swarm: clean_meta_str(swarm, 128),
        member: clean_meta_str(member, 64),
        session_id: clean_meta_str(session_id, 128),
        repo,
        conv_title,
        turns,
    }
}

/// Attach non-empty request metadata and optional `active_wh` onto a structured log entry.
pub fn attach_request_meta(entry: &mut Value, meta: &RequestMeta, active_wh: Option<f64>) {
    let Some(obj) = entry.as_object_mut() else {
        return;
    };
    let fields = [
        ("model", &meta.model),
        ("swarm", &meta.swarm),
        ("member", &meta.member),
        ("session_id", &meta.session_id),
        ("repo", &meta.repo),
        ("conv_title", &meta.conv_title),
    ];
    for (name, value) in fields {
        if let Some(value) = value {
            obj.insert(name.into(), value.as_str().into());
        }
    }
    if let Some(turns) = meta.turns {
        obj.insert("turns".into(), turns.into());
    }
    if let Some(wh) = active_wh {
        obj.insert("active_wh".into(), wh.into());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streamed_openai_responses_usage_does_not_double_count_cached_tokens() {
        let mut tail = UsageTail::new(true);
        tail.feed(
            b"data: {\"type\":\"response.created\",\"response\":{\"usage\":{\"input_tokens\":100,\"input_tokens_details\":{\"cached_tokens\":80}}}}\n\n",
        );
        tail.feed(
            b"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"output_tokens\":25}}}\n\n",
        );
        let usage = tail.usage().expect("usage extracted");
        let (pt, ct, ctok) = extract_normalized_usage_counts("/v1/responses", Some(&usage));
        assert_eq!(pt, Some(100), "OpenAI Responses input_tokens already includes cached_tokens");
        assert_eq!(ct, Some(80));
        assert_eq!(ctok, Some(25));
    }

    #[test]
    fn streamed_anthropic_messages_usage_normalizes_total_prompt_tokens() {
        let mut tail = UsageTail::new(true);
        tail.feed(
            b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":100,\"cache_read_input_tokens\":800,\"cache_creation_input_tokens\":200}}}\n\n",
        );
        tail.feed(
            b"data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":45}}\n\n",
        );
        let usage = tail.usage().expect("usage extracted");
        let (pt, ct, ctok) = extract_normalized_usage_counts("/v1/messages", Some(&usage));
        assert_eq!(pt, Some(1100), "Anthropic total input = 100 + 800 + 200");
        assert_eq!(ct, Some(800));
        assert_eq!(ctok, Some(45));
    }

    #[test]
    fn streamed_openai_responses_extracts_response_model() {
        let mut tail = UsageTail::new(true);
        tail.feed(
            b"data: {\"type\":\"response.created\",\"response\":{\"model\":\"gpt-test-1\",\"usage\":{\"input_tokens\":50}}}\n\n",
        );
        assert_eq!(tail.response_model().as_deref(), Some("gpt-test-1"));
    }

    #[test]
    fn live_stream_progress_counts_deltas_and_anthropic_prompt_usage() {
        let mut oai = UsageTail::new(true);
        oai.feed(b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n");
        assert!(!oai.has_first_token());
        assert_eq!(oai.live_generated_tokens(), 0);
        oai.feed(b"data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\n\n");
        oai.feed(b"data: {\"choices\":[{\"delta\":{\"content\":\" world\"}}]}\n\n");
        assert!(oai.has_first_token());
        assert_eq!(oai.live_generated_tokens(), 2);

        let mut anth = UsageTail::new(true);
        anth.feed(
            b"data: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-test\",\"usage\":{\"input_tokens\":120,\"cache_read_input_tokens\":900,\"cache_creation_input_tokens\":80}}}\n\n",
        );
        assert_eq!(anth.live_prompt_tokens(), Some(1100));
        assert_eq!(anth.live_cached_tokens(), Some(900));
        assert_eq!(anth.response_model().as_deref(), Some("claude-test"));
        anth.feed(b"data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"A\"}}\n\n");
        anth.feed(b"data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":42}}\n\n");
        assert_eq!(anth.live_generated_tokens(), 42);
    }

    #[test]
    fn extract_request_meta_extracts_repo_conv_title_and_turns() {
        let req = serde_json::json!({
            "model": "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
            "system": "You are an assistant.\nWorking directory: /Users/samuelreed/git/oss/mlx-router/.claude/worktrees/smart-label",
            "messages": [
                {
                    "role": "user",
                    "content": "<system-reminder>ignore internal instructions</system-reminder>\nFix the RGL resize overflow on Cluster Traffic & TTFB"
                },
                {
                    "role": "assistant",
                    "content": "Sure, inspecting style.css now."
                },
                {
                    "role": "user",
                    "content": [{"type": "tool_result", "content": "ok"}]
                }
            ]
        });
        let headers = HeaderMap::new();
        let meta = extract_request_meta(&headers, Some(&req), Some("abc123"));
        assert_eq!(meta.repo.as_deref(), Some("mlx-router"));
        assert_eq!(
            meta.conv_title.as_deref(),
            Some("Fix the RGL resize overflow on Cluster Traffic & TTFB")
        );
        assert_eq!(meta.turns, Some(3));

        // Direct ~/git/<repo> path without category bucket (e.g. qwen4-voxel-benchmark)
        let req2 = serde_json::json!({
            "messages": [
                {"role": "system", "content": "Editing /Users/samuelreed/git/qwen4-voxel-benchmark/.scratch/build/scenes/treehouse-village.js"},
                {"role": "user", "content": "<USER_REQUEST>\nBuild a voxel treehouse village scene\n</USER_REQUEST>"}
            ]
        });
        let meta2 = extract_request_meta(&headers, Some(&req2), None);
        assert_eq!(meta2.repo.as_deref(), Some("qwen4-voxel-benchmark"));
        assert_eq!(
            meta2.conv_title.as_deref(),
            Some("Build a voxel treehouse village scene")
        );
        assert_eq!(meta2.turns, Some(2));
    }

    #[test]
    fn extract_request_meta_prefers_explicit_cwd_past_16k_over_skill_git_paths() {
        let padding = "x".repeat(20_000);
        let sys = format!(
            "Skills:\n- foo (/Users/samuelreed/git/aim-configs/skills/foo/SKILL.md)\n{padding}\nWorking directory: /Users/samuelreed/git/oss/mlx-router\n"
        );
        let req = serde_json::json!({
            "system": sys,
            "messages": [{"role": "user", "content": "Hello"}]
        });
        let meta = extract_request_meta(&HeaderMap::new(), Some(&req), None);
        assert_eq!(meta.repo.as_deref(), Some("mlx-router"));
    }

    #[test]
    fn extract_request_meta_prefers_user_env_cwd_over_system_skill_git_paths() {
        let req = serde_json::json!({
            "system": "Available skill: /Users/samuelreed/git/aim-configs/skills/bar/SKILL.md",
            "messages": [
                {
                    "role": "user",
                    "content": "<user_information>\nActive Workspaces:\n- /Users/samuelreed/git/forks/omp\n</user_information>\n<USER_REQUEST>\nFix replay\n</USER_REQUEST>"
                }
            ]
        });
        let meta = extract_request_meta(&HeaderMap::new(), Some(&req), None);
        assert_eq!(meta.repo.as_deref(), Some("omp"));
    }

    #[test]
    fn extract_repo_from_text_supports_xml_cwd_and_ignores_prefix_slashes() {
        assert_eq!(
            extract_repo_from_text("<cwd>/Users/samuelreed/git/oss/mlx-router</cwd>").as_deref(),
            Some("mlx-router")
        );
        assert_eq!(
            extract_repo_from_text("Read/Write Working directory: /Users/samuelreed/git/oss/mlx-router").as_deref(),
            Some("mlx-router")
        );
    }

    #[test]
    fn usage_tail_buffers_caps_and_detects_refusals() {
        let mut tail = UsageTail::new(false);
        let body = serde_json::json!({
            "group": "A",
            "usage": {"prompt_tokens": 23, "completion_tokens": 9, "prompt_tokens_details": {"cached_tokens": 11}}
        })
        .to_string();
        tail.feed(&body.as_bytes()[..15]);
        tail.feed(&body.as_bytes()[15..]);
        assert_eq!(
            tail.usage(),
            Some(serde_json::json!({"prompt_tokens": 23, "completion_tokens": 9, "prompt_tokens_details": {"cached_tokens": 11}}))
        );
        assert!(!tail.has_refusal());

        let mut absent = UsageTail::new(false);
        absent.feed(b"{\"group\":\"A\",\"ok\":true}");
        assert_eq!(absent.usage(), None);
        assert!(!absent.has_refusal());

        let mut oversized = UsageTail::new(false);
        oversized.feed(&vec![b'x'; USAGE_BODY_MAX_BYTES + 1]);
        assert!(oversized.data.is_none());
        assert_eq!(oversized.usage(), None);
        assert!(!oversized.has_refusal());

        let mut stream_tail = UsageTail::new(true);
        let filler = format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"{}\"}}}}]}}\n\n", "a".repeat(200));
        for _ in 0..(USAGE_TAIL_BYTES / filler.len() + 10) {
            stream_tail.feed(filler.as_bytes());
        }
        stream_tail.feed(b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":31,\"completion_tokens\":7,\"prompt_tokens_details\":{\"cached_tokens\":12}}}\n\n");
        stream_tail.feed(b"data: [DONE]\n\n");
        assert!(stream_tail.data.as_ref().unwrap().len() <= USAGE_TAIL_BYTES);
        assert_eq!(
            stream_tail.usage(),
            Some(serde_json::json!({"prompt_tokens": 31, "completion_tokens": 7, "prompt_tokens_details": {"cached_tokens": 12}}))
        );
        assert!(!stream_tail.has_refusal());

        let mut t1 = UsageTail::new(false);
        t1.feed(serde_json::json!({"error": {"reason": "memory_refused", "message": "oom"}}).to_string().as_bytes());
        assert!(t1.has_refusal());

        let mut t2 = UsageTail::new(false);
        t2.feed(serde_json::json!({"error": "model does not fit in GPU memory"}).to_string().as_bytes());
        assert!(t2.has_refusal());

        let mut t3 = UsageTail::new(true);
        t3.feed(b"data: {\"error\":{\"reason\":\"no_memory\"}}\n\n");
        assert!(t3.has_refusal());

        let mut t4 = UsageTail::new(false);
        t4.feed(serde_json::json!({"choices": [{"message": {"content": "does not fit in GPU memory"}}]}).to_string().as_bytes());
        assert!(!t4.has_refusal());
    }
}
