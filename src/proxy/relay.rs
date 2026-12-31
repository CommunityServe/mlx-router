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
use tokio::sync::mpsc;

use crate::router::{is_memory_refusal, obj_is_memory_refusal, Router};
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
pub const PRIORITY_HEADER: &str = "X-Priority";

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
    "x-priority",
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
#[derive(Debug, Clone)]
pub struct UsageTail {
    state: TailState,
}

#[derive(Debug, Clone)]
enum TailState {
    /// A whole non-streaming body; `None` once it outgrew `USAGE_BODY_MAX_BYTES`.
    Buffered(Option<Vec<u8>>),
    Stream(StreamTail),
}

#[derive(Debug, Clone, Default)]
struct StreamTail {
    tail_buf: Vec<u8>,
    line: SseLineState,
    first_event: bool,
    first_token: FirstToken,
    usage: StreamUsage,
    model: Option<String>,
    refused: bool,
    terminal_seen: bool,
    delta_chunks: u64,
}

/// The SSE line being assembled; `Overflowed` drops bytes until the next newline.
#[derive(Debug, Clone)]
enum SseLineState {
    Buffering(Vec<u8>),
    Overflowed,
}

impl Default for SseLineState {
    fn default() -> Self {
        Self::Buffering(Vec::new())
    }
}

impl SseLineState {
    fn pending(&self) -> &[u8] {
        match self {
            Self::Buffering(line) => line,
            Self::Overflowed => &[],
        }
    }
}

/// `Lost` when an oversized line went unscanned before any token was seen.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum FirstToken {
    #[default]
    Pending,
    Seen,
    Lost,
}

/// Which API's usage shape the stream speaks. `Anthropic` is sticky.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum UsageDialect {
    #[default]
    Unknown,
    OpenAi,
    Anthropic,
}

/// Token counts seen so far in an SSE stream.
#[derive(Debug, Clone, Copy, Default)]
struct StreamUsage {
    input: Option<u64>,
    cached: Option<u64>,
    cache_creation: Option<u64>,
    output: Option<u64>,
    dialect: UsageDialect,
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
            self.dialect = UsageDialect::Anthropic;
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
            self.dialect = UsageDialect::Anthropic;
        } else if self.dialect == UsageDialect::Unknown
            && (u.contains_key("prompt_tokens")
                || u.contains_key("prompt_tokens_details")
                || u.contains_key("input_tokens_details"))
        {
            self.dialect = UsageDialect::OpenAi;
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

fn strip_cr(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

/// The payload of an SSE `data:` line, unless it is empty or `[DONE]`.
fn sse_payload(line: &[u8]) -> Option<&str> {
    let payload = std::str::from_utf8(strip_cr(line).strip_prefix(b"data:")?)
        .ok()?
        .trim();
    (!payload.is_empty() && payload != "[DONE]").then_some(payload)
}

/// True for SSE keepalive/heartbeat lines that should not trip streaming `ttfb_ms`
/// (`: keepalive` comments, blank delimiters, and Anthropic `ping` events).
fn is_sse_keepalive_line(trimmed: &[u8]) -> bool {
    if trimmed.is_empty() || trimmed.starts_with(b":") {
        return true;
    }
    if let Some(ev) = trimmed.strip_prefix(b"event:") {
        return ev.trim_ascii() == b"ping";
    }
    if let Some(payload) = sse_payload(trimmed) {
        if payload.contains("\"ping\"") {
            if let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(payload) {
                return obj.len() == 1
                    && obj.get("type").and_then(Value::as_str) == Some("ping");
            }
        }
    }
    false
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

impl StreamTail {
    fn feed(&mut self, chunk: &[u8]) {
        for piece in chunk.split_inclusive(|&b| b == b'\n') {
            match piece.strip_suffix(b"\n") {
                Some(end) => {
                    self.push_bytes(end);
                    self.flush_line();
                }
                None => self.push_bytes(piece),
            }
        }
        self.tail_buf.extend_from_slice(chunk);
        let excess = self.tail_buf.len().saturating_sub(USAGE_TAIL_BYTES);
        self.tail_buf.drain(..excess);
    }

    fn push_bytes(&mut self, bytes: &[u8]) {
        let SseLineState::Buffering(line) = &mut self.line else {
            return;
        };
        if line.len() + bytes.len() <= MAX_SSE_SCAN_LINE_BYTES {
            line.extend_from_slice(bytes);
            return;
        }
        self.line = SseLineState::Overflowed;
        self.first_event = true;
        if self.first_token == FirstToken::Pending {
            self.first_token = FirstToken::Lost;
        }
    }

    /// Scan the finished line and keep its allocation for the next one.
    fn flush_line(&mut self) {
        if let SseLineState::Buffering(mut line) = std::mem::take(&mut self.line) {
            self.inspect_line(&line);
            line.clear();
            self.line = SseLineState::Buffering(line);
        }
    }

    fn inspect_line(&mut self, line: &[u8]) {
        let trimmed = strip_cr(line).trim_ascii();
        if is_sse_keepalive_line(trimmed) {
            return;
        }
        self.first_event = true;
        if let Some(raw_data) = strip_cr(line).strip_prefix(b"data:") {
            if raw_data.trim_ascii() == b"[DONE]" {
                self.terminal_seen = true;
                return;
            }
        }
        let Some(payload) = sse_payload(line) else {
            return;
        };
        if !self.terminal_seen
            && (payload.contains("\"message_stop\"") || payload.contains("\"response.completed\""))
        {
            self.terminal_seen = true;
        }
        // Only JSON-parse SSE lines that can carry a token delta, model name, or usage.
        let need_token = self.first_token == FirstToken::Pending;
        let need_model = self.model.is_none() && payload.contains("\"model\"");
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
        // A refusal is read from an `error`, `reason` or `message` key. `\u` is the only other
        // way JSON can spell those, so a payload with none of the four cannot be one.
        let may_refuse = !self.refused
            && ["\"error\"", "\"reason\"", "\"message\"", "\\u"]
                .iter()
                .any(|marker| payload.contains(marker));
        if !need_token && !need_model && !has_usage && !may_have_delta && !may_refuse {
            return;
        }
        let Ok(value) = serde_json::from_str::<Value>(payload) else {
            return;
        };
        if may_refuse && obj_is_memory_refusal(&value) {
            self.refused = true;
        }
        let Value::Object(obj) = value else {
            return;
        };
        if need_model {
            self.model = clean_model([
                obj.get("model"),
                obj.get("message").and_then(|m| m.get("model")),
                obj.get("response").and_then(|r| r.get("model")),
            ]);
        }
        if (need_token || may_have_delta) && sse_has_token_delta(&obj) {
            self.delta_chunks = self.delta_chunks.saturating_add(1);
            if need_token {
                self.first_token = FirstToken::Seen;
            }
        }
        if has_usage {
            self.usage.absorb(&obj);
        }
    }

    fn usage(&self) -> Option<Value> {
        let base = extract_usage(&self.tail_buf, Some(true));

        // Also inspect any trailing unterminated SSE line.
        let mut seen = self.usage;
        let trailing = sse_payload(self.line.pending());
        if let Some(Ok(Value::Object(obj))) = trailing.map(serde_json::from_str::<Value>) {
            seen.absorb(&obj);
        }
        if [seen.input, seen.cached, seen.cache_creation, seen.output] == [None; 4] {
            return base;
        }
        let anthropic = seen.dialect == UsageDialect::Anthropic;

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
                if anthropic {
                    merged.insert("cache_read_input_tokens".into(), v.into());
                } else {
                    let details = serde_json::json!({ "cached_tokens": v });
                    merged.insert("input_tokens_details".into(), details);
                }
            }
        }
        if anthropic && !merged.contains_key("cache_creation_input_tokens") {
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

    fn has_refusal(&self) -> bool {
        self.refused
            || is_memory_refusal(strip_cr(self.line.pending()), true)
            || is_memory_refusal(&self.tail_buf, true)
    }
}

impl Default for UsageTail {
    fn default() -> Self {
        Self::new(false)
    }
}

impl UsageTail {
    pub fn new(is_stream: bool) -> Self {
        let state = if is_stream {
            TailState::Stream(StreamTail::default())
        } else {
            TailState::Buffered(Some(Vec::new()))
        };
        Self { state }
    }

    pub fn is_stream(&self) -> bool {
        matches!(self.state, TailState::Stream(_))
    }

    fn stream(&self) -> Option<&StreamTail> {
        match &self.state {
            TailState::Stream(stream) => Some(stream),
            TailState::Buffered(_) => None,
        }
    }

    pub fn has_first_event(&self) -> bool {
        match &self.state {
            TailState::Buffered(_) => true,
            TailState::Stream(stream) => stream.first_event,
        }
    }

    pub fn has_first_token(&self) -> bool {
        self.stream()
            .is_some_and(|s| s.first_token == FirstToken::Seen)
    }

    pub fn saw_terminal(&self) -> bool {
        self.stream().is_some_and(|s| s.terminal_seen)
    }

    /// Best-effort live generated token count while streaming: prefers explicit
    /// `usage.output_tokens`/`completion_tokens` when reported mid-stream,
    /// otherwise falls back to the number of token-carrying SSE delta chunks.
    pub fn live_generated_tokens(&self) -> u64 {
        self.stream().map_or(0, |s| {
            s.usage.output.filter(|&v| v > 0).unwrap_or(s.delta_chunks)
        })
    }

    /// Best-effort live total prompt tokens when reported early in the stream
    /// (e.g., Anthropic `message_start` usage).
    pub fn live_prompt_tokens(&self) -> Option<u64> {
        let u = &self.stream()?.usage;
        if u.dialect != UsageDialect::Anthropic {
            return u.input;
        }
        [u.input, u.cached, u.cache_creation]
            .into_iter()
            .flatten()
            .reduce(u64::saturating_add)
    }

    /// Best-effort live cached prompt tokens when reported early in the stream.
    pub fn live_cached_tokens(&self) -> Option<u64> {
        self.stream()?.usage.cached
    }

    pub fn flush_sse_line(&mut self) {
        if let TailState::Stream(stream) = &mut self.state {
            stream.flush_line();
        }
    }

    pub fn feed(&mut self, chunk: &[u8]) {
        match &mut self.state {
            TailState::Stream(stream) => stream.feed(chunk),
            TailState::Buffered(data) => {
                let Some(buf) = data else {
                    return;
                };
                buf.extend_from_slice(chunk);
                if buf.len() > USAGE_BODY_MAX_BYTES {
                    *data = None;
                }
            }
        }
    }

    pub fn usage(&self) -> Option<Value> {
        match &self.state {
            TailState::Stream(stream) => stream.usage(),
            TailState::Buffered(data) => extract_usage(data.as_deref()?, Some(false)),
        }
    }

    pub fn response_model(&self) -> Option<String> {
        match &self.state {
            TailState::Stream(stream) => stream.model.clone(),
            TailState::Buffered(data) => {
                let body = serde_json::from_slice::<Value>(data.as_deref()?).ok()?;
                clean_model([body.get("model")])
            }
        }
    }

    pub fn has_refusal(&self) -> bool {
        match &self.state {
            TailState::Stream(stream) => stream.has_refusal(),
            TailState::Buffered(data) => data
                .as_deref()
                .is_some_and(|buf| is_memory_refusal(buf, false)),
        }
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
        && (u.contains_key("cache_read_input_tokens")
            || u.contains_key("cache_creation_input_tokens")
            || (!u.contains_key("input_tokens_details") && path == "/v1/messages"));
    if !is_anthropic_shape {
        return (raw_pt, ct, ctok);
    }
    let total = [
        u.get("input_tokens").and_then(Value::as_u64),
        u.get("cache_read_input_tokens")
            .and_then(Value::as_u64)
            .or(ct),
        u.get("cache_creation_input_tokens").and_then(Value::as_u64),
    ]
    .into_iter()
    .flatten()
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

/// Where a live stream is: before or after its first token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayPhase {
    Prefilling,
    Generating,
}

impl RelayPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prefilling => "prefilling",
            Self::Generating => "generating",
        }
    }
}

/// Live streaming progress snapshot emitted on phase transitions and throttled ticks.
#[derive(Debug, Clone)]
pub struct RelayProgress {
    pub phase: RelayPhase,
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

/// How a relay ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayEnd {
    /// The whole upstream body was handed to the client.
    Complete,
    /// Upstream failed, timed out, or closed short of `Content-Length`.
    UpstreamCut,
    /// The client hung up.
    ClientGone,
    /// The client stopped reading for `read_timeout`.
    ClientStalledCut,
}

impl RelayEnd {
    pub fn client_gone(self) -> bool {
        matches!(self, Self::ClientGone | Self::ClientStalledCut)
    }

    /// The client must see an aborted connection, never a clean EOF.
    fn truncates(self) -> bool {
        matches!(self, Self::UpstreamCut | Self::ClientStalledCut)
    }
}

#[derive(Debug, Clone)]
pub struct RelayOutcome {
    pub ttfb_ms: Option<f64>,
    pub ttft_ms: Option<f64>,
    pub duration_ms: f64,
    pub bytes_out: u64,
    pub end: RelayEnd,
    pub tail: UsageTail,
}

/// Streaming `Body` wrapper driven by an upstream pump task.
/// Dropping it closes the channel, which the pump task sees as `client_gone`.
pub struct RelayBody {
    rx: mpsc::Receiver<Result<Frame<Bytes>, RelayCutError>>,
    bytes_delivered: Arc<AtomicU64>,
    cut_flag: Arc<AtomicBool>,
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
            Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(err))),
            Poll::Ready(None) => {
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

pub(super) async fn wait_force_cancel(rx: Option<&mut tokio::sync::watch::Receiver<bool>>) {
    let Some(rx) = rx else {
        std::future::pending::<()>().await;
        return;
    };
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

/// Start streaming `upstream_body` to the client via a `RelayBody`, with optional live progress.
/// The returned `ProxyBody` yields `Err(RelayCutError)` if upstream fails or truncates before
/// `expected_len`, and invokes `on_finish` before releasing upstream resources.
#[allow(clippy::too_many_arguments)]
pub fn start_streaming_relay_cancellable(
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
    mut cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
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
            end: RelayEnd::Complete,
            tail: UsageTail::new(is_stream),
        };
        on_finish(outcome);
        return builder.body(empty_body()).expect("valid empty response");
    }

    // Use small channel capacity so client disconnects back-pressure and bytes_delivered is tight.
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, RelayCutError>>(2);
    let bytes_delivered = Arc::new(AtomicU64::new(0));
    let cut_flag = Arc::new(AtomicBool::new(false));

    let bytes_delivered_c = Arc::clone(&bytes_delivered);
    let cut_flag_c = Arc::clone(&cut_flag);

    tokio::spawn(async move {
        let mut tail = UsageTail::new(is_stream);
        let mut ttfb_ms: Option<f64> = None;
        let mut ttft_ms: Option<f64> = None;
        let mut bytes_from_upstream: u64 = 0;
        let mut last_progress_at: f64 = 0.0;
        let mut last_progress_phase: Option<RelayPhase> = None;

        let mut forced_cancel = false;
        let end = loop {
            let next_frame = tokio::select! {
                res = tokio::time::timeout(read_timeout, upstream_body.frame()) => res,
                _ = tx.closed() => break RelayEnd::ClientGone,
                _ = wait_force_cancel(cancel_rx.as_mut()) => {
                    forced_cancel = true;
                    break RelayEnd::ClientGone;
                }
            };

            match next_frame {
                Ok(Some(Ok(frame))) => {
                    // Upstream trailers are ignored in the HTTP/1.1 chunked relay.
                    let Some(data) = frame.data_ref().filter(|d| !d.is_empty()) else {
                        continue;
                    };
                    bytes_from_upstream += data.len() as u64;
                    let now = router.now();
                    tail.feed(data);
                    if ttfb_ms.is_none() && tail.has_first_event() {
                        ttfb_ms = Some((now - t0) * 1000.0);
                    }
                    if ttft_ms.is_none() && tail.has_first_token() {
                        ttft_ms = Some((now - t0) * 1000.0);
                    }
                    if let Some(cb) = on_progress.as_mut() {
                        let phase = if ttft_ms.is_some() {
                            RelayPhase::Generating
                        } else {
                            RelayPhase::Prefilling
                        };
                        if last_progress_phase != Some(phase) || (now - last_progress_at) >= 0.25 {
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
                            last_progress_phase = Some(phase);
                        }
                    }
                    let send = tx.send(Ok(Frame::data(data.clone())));
                    tokio::select! {
                        res = tokio::time::timeout(read_timeout, send) => match res {
                            Ok(Ok(())) => {}
                            Ok(Err(_)) => break RelayEnd::ClientGone,
                            Err(_) => break RelayEnd::ClientStalledCut,
                        },
                        _ = wait_force_cancel(cancel_rx.as_mut()) => {
                            forced_cancel = true;
                            break RelayEnd::ClientGone;
                        }
                    }
                }
                Ok(Some(Err(_))) | Err(_) => break RelayEnd::UpstreamCut,
                Ok(None) => {
                    if expected_len.is_some_and(|cl| bytes_from_upstream < cl) {
                        break RelayEnd::UpstreamCut;
                    }
                    if ttfb_ms.is_none() || ttft_ms.is_none() {
                        tail.flush_sse_line();
                        if ttft_ms.is_none() && tail.has_first_token() {
                            ttft_ms = Some((router.now() - t0) * 1000.0);
                        }
                    }
                    if ttfb_ms.is_none() {
                        ttfb_ms = Some((router.now() - t0) * 1000.0);
                    }
                    break RelayEnd::Complete;
                }
            }
        };

        // Set before on_finish and drop(tx) so a client that resumes late never reads a clean EOF.
        if end.truncates() || forced_cancel {
            cut_flag_c.store(true, Ordering::Release);
        }
        if forced_cancel {
            let cut_send_wait = read_timeout.min(Duration::from_secs(1));
            let _ = tokio::time::timeout(cut_send_wait, tx.send(Err(RelayCutError))).await;
        }
        if end == RelayEnd::UpstreamCut {
            router.cut(&backend.name);
            let cut_send_wait = read_timeout.min(Duration::from_secs(2));
            let _ = tokio::time::timeout(cut_send_wait, tx.send(Err(RelayCutError))).await;
        }
        drop(upstream_body);
        if end != RelayEnd::Complete {
            if let Some(h) = upstream_conn {
                h.abort();
            }
        }
        // Run on_finish BEFORE dropping tx so committed branch checkpoints, prompt credit,
        // and updated demand are visible with happens-before ordering before the client sees EOF.
        let bytes_out = if end.client_gone() {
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
            end,
            tail,
        });
        drop(tx);
    });

    let relay_body = RelayBody {
        rx,
        bytes_delivered,
        cut_flag,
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
    pub last_prompt: Option<String>,
    pub turns: Option<u32>,
    pub priority: crate::types::RequestPriority,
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

fn is_global_skill_or_config_path(tok: &str) -> bool {
    let lower = tok.to_ascii_lowercase();
    lower.contains("/.agents/skills/")
        || lower.contains("/.claude/skills/")
        || lower.contains("/.gemini/skills/")
        || lower.contains("/aim-configs/")
        || lower.ends_with("/aim-configs")
}

fn extract_git_path_repo_from_text(text: &str) -> Option<String> {
    let slice = slice_to_max_bytes(text, MAX_REPO_SCAN_BYTES);
    slice.match_indices("/git/").find_map(|(pos, _)| {
        let tok_start = slice[..pos]
            .rfind(|c: char| {
                c.is_whitespace()
                    || matches!(c, '"' | '\'' | '`' | '(' | '[' | '<' | ',' | ';')
            })
            .map_or(0, |i| i + slice[i..].chars().next().map_or(1, char::len_utf8));
        scan_path_token(&slice[tok_start..])
            .filter(|tok| tok.contains("/git/") && !is_global_skill_or_config_path(tok))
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
        || lower.starts_with("attached image(s) from tool result")
        || lower.starts_with("attached image from tool result")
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
    fn scan<'a>(
        mut iter: impl Iterator<Item = &'a Value>,
        extractor: fn(&str) -> Option<String>,
    ) -> Option<String> {
        let mut budget = MAX_REPO_SCAN_BYTES;
        iter.find_map(|c| find_repo_in_value(c, extractor, &mut budget))
    }
    let sys = obj.get("system").into_iter().chain(
        msgs.iter()
            .filter(|m| matches!(role_of(m), "system" | "developer"))
            .filter_map(|m| m.get("content")),
    );
    if let Some(repo) = scan(sys, extractor) {
        return Some(repo);
    }
    // Tail user turns first: compacted sessions and mid-session `cd`s put the live cwd there.
    let tail_user = msgs
        .iter()
        .rev()
        .filter(|m| role_of(m) == "user")
        .take(4)
        .filter_map(|m| m.get("content"));
    if let Some(repo) = scan(tail_user, extractor) {
        return Some(repo);
    }
    let early_user = msgs
        .iter()
        .filter(|m| role_of(m) == "user")
        .take(4)
        .filter_map(|m| m.get("content"));
    scan(early_user, extractor)
}

fn extract_conv_context(
    obj: &Map<String, Value>,
) -> (Option<String>, Option<String>, Option<String>, Option<u32>) {
    let msgs = obj
        .get("messages")
        .or_else(|| obj.get("input"))
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    let turns = (!msgs.is_empty()).then_some(msgs.len() as u32);

    // Pass 1: explicit workspace/cwd headers across system, developer, and user turns
    // before falling back to any /git/ path (which can match global skills like aim-configs).
    let repo = find_repo_in_context(obj, msgs, extract_explicit_repo_from_text)
        .or_else(|| find_repo_in_context(obj, msgs, extract_git_path_repo_from_text));

    let clean_user = |m: &Value| {
        (role_of(m) == "user")
            .then(|| m.get("content"))
            .flatten()
            .and_then(|c| clean_title_snippet(&collect_content_text(c, 8192), 84))
    };
    let conv_title = msgs.iter().find_map(clean_user);
    let last_prompt = msgs
        .iter()
        .rev()
        .find_map(clean_user)
        .filter(|last| conv_title.as_deref() != Some(last.as_str()));

    (repo, conv_title, last_prompt, turns)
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
    let (repo, conv_title, last_prompt, turns) = obj.map(extract_conv_context).unwrap_or_default();
    let priority = header_str(headers, &[PRIORITY_HEADER])
        .map(crate::types::RequestPriority::parse_header)
        .unwrap_or_default();

    RequestMeta {
        model,
        swarm: clean_meta_str(swarm, 128),
        member: clean_meta_str(member, 64),
        session_id: clean_meta_str(session_id, 128),
        repo,
        conv_title,
        last_prompt,
        turns,
        priority,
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
        ("last_prompt", &meta.last_prompt),
    ];
    for (name, value) in fields {
        if let Some(value) = value {
            obj.insert(name.into(), value.as_str().into());
        }
    }
    if let Some(turns) = meta.turns {
        obj.insert("turns".into(), turns.into());
    }
    if meta.priority != crate::types::RequestPriority::Normal {
        obj.insert("priority".into(), meta.priority.as_str().into());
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
        assert_eq!(meta2.last_prompt, None);
    }

    #[test]
    fn extract_request_meta_distinguishes_conv_title_and_last_prompt_across_tool_results() {
        let headers = HeaderMap::new();
        let req = serde_json::json!({
            "messages": [
                {"role": "user", "content": "Investigate why idle sleep keeps waking S2"},
                {"role": "assistant", "content": "Checking logs."},
                {"role": "user", "content": [{"type": "tool_result", "content": "old tool output"}]},
                {"role": "user", "content": "Now patch promote_wake and add a regression test"},
                {"role": "assistant", "content": "Editing sleep.rs."},
                {"role": "user", "content": "Attached image(s) from tool result:"},
                {"role": "user", "content": [{"type": "tool_result", "content": "cargo test output"}]}
            ]
        });
        let meta = extract_request_meta(&headers, Some(&req), Some("sess-1"));
        assert_eq!(
            meta.conv_title.as_deref(),
            Some("Investigate why idle sleep keeps waking S2")
        );
        assert_eq!(
            meta.last_prompt.as_deref(),
            Some("Now patch promote_wake and add a regression test")
        );
        assert_eq!(meta.turns, Some(7));

        let mut entry = serde_json::json!({});
        attach_request_meta(&mut entry, &meta, None);
        assert_eq!(
            entry.get("last_prompt").and_then(Value::as_str),
            Some("Now patch promote_wake and add a regression test")
        );

        let single = serde_json::json!({
            "messages": [
                {"role": "user", "content": "Single turn question"},
                {"role": "assistant", "content": "Working"},
                {"role": "user", "content": [{"type": "tool_result", "content": "ignored"}]}
            ]
        });
        let single_meta = extract_request_meta(&headers, Some(&single), None);
        assert_eq!(single_meta.conv_title.as_deref(), Some("Single turn question"));
        assert_eq!(single_meta.last_prompt, None);
        let mut single_entry = serde_json::json!({});
        attach_request_meta(&mut single_entry, &single_meta, None);
        assert!(single_entry.get("last_prompt").is_none());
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
    fn extract_request_meta_finds_omp_tail_cwd_and_ignores_global_aim_configs_skills() {
        let mut messages = vec![
            serde_json::json!({"role": "user", "content": "Prior model work/tool state available. MUST build on prior work; NEVER duplicate prior work."}),
            serde_json::json!({"role": "user", "content": "turn 2"}),
            serde_json::json!({"role": "user", "content": "turn 3"}),
            serde_json::json!({"role": "user", "content": "turn 4"}),
            serde_json::json!({"role": "user", "content": "turn 5"}),
            serde_json::json!({
                "role": "user",
                "content": "<system-reminder>\nToday: 2026-12-28; current working directory: '/Users/samuelreed/git/oss/tribes'. Do not repeat this information in your reply.\n</system-reminder>\nrun baseline"
            }),
        ];
        let req = serde_json::json!({
            "system": "Skills:\n- foo (/Users/samuelreed/git/aim-configs/skills/foo/SKILL.md)",
            "messages": messages,
        });
        let meta = extract_request_meta(&HeaderMap::new(), Some(&req), None);
        assert_eq!(meta.repo.as_deref(), Some("tribes"));

        // Without an explicit cwd, global aim-configs skill paths must not produce a false badge.
        messages.pop();
        let req_no_cwd = serde_json::json!({
            "system": "Skills:\n- foo (/Users/samuelreed/git/aim-configs/skills/foo/SKILL.md)",
            "messages": messages,
        });
        assert_eq!(
            extract_request_meta(&HeaderMap::new(), Some(&req_no_cwd), None).repo,
            None
        );

        // Explicit cwd inside aim-configs still resolves to aim-configs.
        let req_real_aim = serde_json::json!({
            "system": "Working directory: /Users/samuelreed/git/aim-configs\n",
            "messages": [{"role": "user", "content": "edit skill"}]
        });
        assert_eq!(
            extract_request_meta(&HeaderMap::new(), Some(&req_real_aim), None)
                .repo
                .as_deref(),
            Some("aim-configs")
        );

        // User repos containing /skills/ or SKILL.md, a second /git/ path on the same line after
        // aim-configs, and early_user after a huge tail turn must all resolve properly.
        for (text, want) in [
            ("editing /Users/samuelreed/git/oss/my-app/src/skills/loader.rs", "my-app"),
            ("editing /Users/samuelreed/git/oss/skills/README.md", "skills"),
            ("editing /Users/samuelreed/git/oss/my-app/SKILL.md", "my-app"),
            (
                "Skills: foo (/Users/samuelreed/git/aim-configs/skills/foo/SKILL.md) repo (/Users/samuelreed/git/oss/mlx-router/src/main.rs)",
                "mlx-router",
            ),
            (
                "see\u{00A0}/Users/samuelreed/git/oss/mlx-router/src/main.rs",
                "mlx-router",
            ),
            (
                "see\u{3000}/Users/samuelreed/git/oss/mlx-router/src/main.rs",
                "mlx-router",
            ),
        ] {
            let req = serde_json::json!({ "messages": [{"role": "user", "content": text}] });
            assert_eq!(
                extract_request_meta(&HeaderMap::new(), Some(&req), None).repo.as_deref(),
                Some(want),
                "case: {text}"
            );
        }
        let huge = "x".repeat(300_000);
        let req_huge_tail = serde_json::json!({
            "messages": [
                {"role": "user", "content": "Active Workspaces:\n- /Users/samuelreed/git/oss/real-repo"},
                {"role": "user", "content": "t2"},
                {"role": "user", "content": "t3"},
                {"role": "user", "content": "t4"},
                {"role": "user", "content": huge},
            ]
        });
        assert_eq!(
            extract_request_meta(&HeaderMap::new(), Some(&req_huge_tail), None)
                .repo
                .as_deref(),
            Some("real-repo")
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
        assert!(matches!(oversized.state, TailState::Buffered(None)));
        assert_eq!(oversized.usage(), None);
        assert!(!oversized.has_refusal());

        let mut stream_tail = UsageTail::new(true);
        let filler = format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"{}\"}}}}]}}\n\n", "a".repeat(200));
        for _ in 0..(USAGE_TAIL_BYTES / filler.len() + 10) {
            stream_tail.feed(filler.as_bytes());
        }
        stream_tail.feed(b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":31,\"completion_tokens\":7,\"prompt_tokens_details\":{\"cached_tokens\":12}}}\n\n");
        stream_tail.feed(b"data: [DONE]\n\n");
        assert!(stream_tail.stream().unwrap().tail_buf.len() <= USAGE_TAIL_BYTES);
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

    #[test]
    fn anthropic_stream_usage_survives_a_later_openai_shaped_event() {
        let mut tail = UsageTail::new(true);
        tail.feed(
            b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":100,\"cache_read_input_tokens\":800,\"cache_creation_input_tokens\":200}}}\n\n",
        );
        tail.feed(
            b"data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":45,\"input_tokens_details\":{\"cached_tokens\":800}}}\n\n",
        );
        let usage = tail.usage().expect("usage extracted");
        assert_eq!(usage["cache_creation_input_tokens"], 200);
        assert_eq!(tail.live_prompt_tokens(), Some(1100));
        assert_eq!(
            extract_normalized_usage_counts("/v1/messages", Some(&usage)),
            (Some(1100), Some(800), Some(45))
        );
    }

    #[tokio::test]
    async fn slow_reader_stall_ends_as_client_stalled_cut_and_never_as_clean_eof() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\
                        Transfer-Encoding: chunked\r\n\r\n";
            let _ = sock.write_all(head.as_bytes()).await;
            for _ in 0..8 {
                let _ = sock.write_all(b"9\r\ndata: a\n\n\r\n").await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) =
            hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
                .await
                .unwrap();
        tokio::spawn(conn);
        let request = http::Request::new(Empty::<Bytes>::new());
        let (parts, body) = sender.send_request(request).await.unwrap().into_parts();

        let router = Router::builder(vec![crate::router::test_support::make_spec(
            "A",
            addr.port(),
            "studio1",
        )])
        .build();
        let backend = router.backend_specs().remove(0);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let response = start_streaming_relay_cancellable(
            Arc::clone(&router),
            backend,
            &parts.headers,
            body,
            None,
            Duration::from_millis(200),
            router.now(),
            parts.status,
            false,
            None,
            None,
            Box::new(move |outcome| {
                let _ = done_tx.send(outcome.end);
            }),
        );

        let end = tokio::time::timeout(Duration::from_secs(3), done_rx)
            .await
            .expect("stall must finalize")
            .unwrap();
        assert_eq!(end, RelayEnd::ClientStalledCut);
        assert!(response.into_body().collect().await.is_err());
        upstream.abort();
    }

    #[tokio::test]
    async fn streaming_relay_force_cancel_unblocks_full_channel() {
        use hyper_util::rt::TokioIo;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 1024];
            let _ = sock.read(&mut req_buf).await;
            let _ = sock
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
                )
                .await;
            for i in 0..8 {
                let chunk = format!("data: {i}\n\n");
                let wire = format!("{:x}\r\n{chunk}\r\n", chunk.len());
                if sock.write_all(wire.as_bytes()).await.is_err() {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        });

        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let req = http::Request::builder()
            .uri("/v1/chat/completions")
            .body(Empty::<Bytes>::new())
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let (parts, body) = resp.into_parts();

        let router = Router::builder(vec![crate::router::test_support::make_spec(
            "A",
            addr.port(),
            "studio1",
        )])
        .build();
        let backend = router.backend_specs().remove(0);
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let response = start_streaming_relay_cancellable(
            Arc::clone(&router),
            backend,
            &parts.headers,
            body,
            None,
            Duration::from_secs(8),
            router.now(),
            parts.status,
            false,
            None,
            Some(cancel_rx),
            Box::new(move |outcome| {
                let _ = done_tx.send(outcome.end);
            }),
        );

        tokio::time::sleep(Duration::from_millis(80)).await;
        cancel_tx.send(true).unwrap();

        let end = tokio::time::timeout(Duration::from_secs(2), done_rx)
            .await
            .expect("force-cancel must unblock full channel within 2s")
            .unwrap();
        assert_eq!(end, RelayEnd::ClientGone);
        assert!(response.into_body().collect().await.is_err());
        upstream.abort();
    }

    #[test]
    fn single_parse_refusal_detection_matches_is_memory_refusal_line_by_line() {
        let payloads = [
            r#"{"error":{"reason":"memory_refused","message":"oom"}}"#,
            r#"{"error":"model does not fit in GPU memory"}"#,
            r#"{"reason":"no_memory"}"#,
            r#"{"message":"does not fit in GPU memory"}"#,
            r#"{"error":null,"reason":"memory_refused"}"#,
            r#"{"err\u006fr":"model does not fit in GPU memory"}"#,
            r#"{"choices":[],"error":{"reason":"memory_refused"}}"#,
            r#"{"choices":[{"delta":{"content":"does not fit in GPU memory"}}]}"#,
            r#"{"choices":[{"finish_reason":"stop"}]}"#,
            r#"{"error":{"reason":"other","message":"does not fit in GPU memory"}}"#,
            r#"["memory_refused"]"#,
            r#"{"error":"#,
        ];
        for payload in payloads {
            for line in [format!("data: {payload}\n"), format!("data:{payload}\r\n")] {
                let mut tail = StreamTail::default();
                let (head, rest) = line.as_bytes().split_at(line.len() / 2);
                tail.feed(head);
                tail.feed(rest);
                let expected = is_memory_refusal(strip_cr(line.trim_end().as_bytes()), true);
                assert_eq!(tail.refused, expected, "{line:?}");
            }
        }
    }

    #[test]
    fn sse_line_buffer_is_reused_and_overflows_only_past_the_cap() {
        let mut tail = StreamTail::default();
        tail.feed(&vec![b'x'; MAX_SSE_SCAN_LINE_BYTES]);
        assert_eq!(tail.line.pending().len(), MAX_SSE_SCAN_LINE_BYTES);
        tail.feed(b"\nshort");
        let SseLineState::Buffering(line) = &tail.line else {
            panic!("line should be buffering");
        };
        assert!(line.capacity() >= MAX_SSE_SCAN_LINE_BYTES);
        tail.feed(&vec![b'x'; MAX_SSE_SCAN_LINE_BYTES]);
        assert!(matches!(tail.line, SseLineState::Overflowed));
        assert_eq!(tail.first_token, FirstToken::Lost);
        tail.feed(b"\ndata: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n");
        assert_eq!(tail.delta_chunks, 1);
    }

    #[test]
    fn sse_keepalives_and_pings_do_not_trigger_first_event() {
        let mut openai = UsageTail::new(true);
        openai.feed(b": keepalive\n\n");
        assert!(!openai.has_first_event());
        assert!(!openai.has_first_token());
        openai.feed(b": ping\r\n\r\n");
        assert!(!openai.has_first_event());
        openai.feed(b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n");
        assert!(openai.has_first_event());
        assert!(!openai.has_first_token());

        let mut anthropic = UsageTail::new(true);
        anthropic.feed(b"event: ping\ndata: {\"type\":\"ping\"}\n\n");
        assert!(!anthropic.has_first_event());
        anthropic.feed(b"event: message_start\ndata: {\"type\":\"message_start\"}\n\n");
        assert!(anthropic.has_first_event());

        let buffered = UsageTail::new(false);
        assert!(buffered.has_first_event());
    }
}
