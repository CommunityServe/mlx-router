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
use http_body_util::{combinators::BoxBody, BodyExt, Empty, Full};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use serde_json::{Map, Value};
use tokio::sync::{mpsc, Notify};

use crate::router::{is_memory_refusal, Router};
use crate::types::BackendSpec;

pub const USAGE_TAIL_BYTES: usize = 8192;
pub const USAGE_BODY_MAX_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BUFFERED_400_BYTES: usize = 4 * 1024 * 1024;
const MAX_SSE_SCAN_LINE_BYTES: usize = 65536;
pub const REQUEST_ID_HEADER: &str = "X-DS41-Request-Id";
pub const GROUP_HEADER: &str = "X-DS41-Group";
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
#[derive(Debug, Clone)]
pub struct UsageTail {
    pub is_stream: bool,
    data: Option<Vec<u8>>,
    sse_line_buf: Vec<u8>,
    sse_line_overflow: bool,
    stream_input_tokens: Option<u64>,
    stream_cached_tokens: Option<u64>,
    stream_cache_creation_tokens: Option<u64>,
    stream_output_tokens: Option<u64>,
    stream_usage_is_anthropic: bool,
    stream_model: Option<String>,
    stream_refused: bool,
    first_token_seen: bool,
    first_token_lost: bool,
    stream_delta_chunks: u64,
}

fn non_empty_str(obj: &Map<String, Value>, key: &str) -> bool {
    obj.get(key)
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
}

fn sse_has_token_delta(obj: &Map<String, Value>) -> bool {
    if let Some(ev_type) = obj.get("type").and_then(Value::as_str) {
        if ev_type == "content_block_delta" {
            if let Some(delta) = obj.get("delta").and_then(Value::as_object) {
                if non_empty_str(delta, "text")
                    || non_empty_str(delta, "thinking")
                    || non_empty_str(delta, "partial_json")
                {
                    return true;
                }
            }
        } else if matches!(
            ev_type,
            "response.output_text.delta"
                | "response.reasoning_text.delta"
                | "response.reasoning_summary_text.delta"
                | "response.function_call_arguments.delta"
        ) && non_empty_str(obj, "delta")
        {
            return true;
        }
    }
    if let Some(choices) = obj.get("choices").and_then(Value::as_array) {
        for choice in choices {
            let Some(c) = choice.as_object() else {
                continue;
            };
            if non_empty_str(c, "text") {
                return true;
            }
            if let Some(delta) = c.get("delta").and_then(Value::as_object) {
                if non_empty_str(delta, "content")
                    || non_empty_str(delta, "reasoning_content")
                    || non_empty_str(delta, "reasoning")
                {
                    return true;
                }
                if let Some(tool_calls) = delta.get("tool_calls").and_then(Value::as_array) {
                    for tc in tool_calls {
                        if let Some(func) = tc.get("function").and_then(Value::as_object) {
                            if non_empty_str(func, "name") || non_empty_str(func, "arguments") {
                                return true;
                            }
                        }
                    }
                }
            }
        }
    }
    false
}

impl UsageTail {
    pub fn new(is_stream: bool) -> Self {
        Self {
            is_stream,
            data: Some(Vec::new()),
            sse_line_buf: Vec::new(),
            sse_line_overflow: false,
            stream_input_tokens: None,
            stream_cached_tokens: None,
            stream_cache_creation_tokens: None,
            stream_output_tokens: None,
            stream_usage_is_anthropic: false,
            stream_model: None,
            stream_refused: false,
            first_token_seen: false,
            first_token_lost: false,
            stream_delta_chunks: 0,
        }
    }

    pub fn has_first_token(&self) -> bool {
        self.first_token_seen && !self.first_token_lost
    }

    /// Best-effort live generated token count while streaming: prefers explicit
    /// `usage.output_tokens`/`completion_tokens` when reported mid-stream,
    /// otherwise falls back to the number of token-carrying SSE delta chunks.
    pub fn live_generated_tokens(&self) -> u64 {
        self.stream_output_tokens
            .filter(|&v| v > 0)
            .unwrap_or(self.stream_delta_chunks)
    }

    /// Best-effort live total prompt tokens when reported early in the stream
    /// (e.g., Anthropic `message_start` usage).
    pub fn live_prompt_tokens(&self) -> Option<u64> {
        if self.stream_usage_is_anthropic {
            if self.stream_input_tokens.is_none()
                && self.stream_cached_tokens.is_none()
                && self.stream_cache_creation_tokens.is_none()
            {
                return None;
            }
            return Some(
                self.stream_input_tokens
                    .unwrap_or(0)
                    .saturating_add(self.stream_cached_tokens.unwrap_or(0))
                    .saturating_add(self.stream_cache_creation_tokens.unwrap_or(0)),
            );
        }
        self.stream_input_tokens
    }

    /// Best-effort live cached prompt tokens when reported early in the stream.
    pub fn live_cached_tokens(&self) -> Option<u64> {
        self.stream_cached_tokens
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
        let trimmed = line.strip_suffix(b"\r").unwrap_or(line);
        let Some(rest) = trimmed.strip_prefix(b"data:") else {
            return;
        };
        let Ok(payload) = std::str::from_utf8(rest) else {
            return;
        };
        let payload = payload.trim();
        if payload.is_empty() || payload == "[DONE]" {
            return;
        }
        if !self.stream_refused && is_memory_refusal(trimmed, true) {
            self.stream_refused = true;
        }
        // Only JSON-parse SSE lines that can carry a token delta, model name, or usage.
        let need_token = !self.first_token_seen && !self.first_token_lost;
        let need_model = self.stream_model.is_none() && payload.contains("\"model\"");
        let has_usage = payload.contains("\"usage\"");
        let may_have_delta = payload.contains("\"delta\"")
            || payload.contains("\"content\"")
            || payload.contains("\"text\"")
            || payload.contains("\"reasoning")
            || payload.contains("\"tool_calls\"");
        if !need_token && !need_model && !has_usage && !may_have_delta {
            return;
        }
        let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(payload) else {
            return;
        };
        if need_model {
            let mdl = obj
                .get("model")
                .and_then(Value::as_str)
                .or_else(|| {
                    obj.get("message")
                        .and_then(Value::as_object)
                        .and_then(|m| m.get("model"))
                        .and_then(Value::as_str)
                })
                .or_else(|| {
                    obj.get("response")
                        .and_then(Value::as_object)
                        .and_then(|r| r.get("model"))
                        .and_then(Value::as_str)
                })
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Some(m) = mdl {
                self.stream_model = Some(m.chars().take(128).collect());
            }
        }
        if (need_token || may_have_delta) && sse_has_token_delta(&obj) {
            self.stream_delta_chunks = self.stream_delta_chunks.saturating_add(1);
            if need_token {
                self.first_token_seen = true;
            }
        }
        if !has_usage {
            return;
        }
        if let Some(u) = obj
            .get("message")
            .and_then(|m| m.as_object())
            .and_then(|m| m.get("usage"))
            .and_then(|u| u.as_object())
        {
            self.stream_usage_is_anthropic = true;
            if let Some(v) = u.get("input_tokens").and_then(|v| v.as_u64()) {
                self.stream_input_tokens = Some(v);
            }
            if let Some(v) = u.get("cache_read_input_tokens").and_then(|v| v.as_u64()) {
                self.stream_cached_tokens = Some(v);
            }
            if let Some(v) = u.get("cache_creation_input_tokens").and_then(|v| v.as_u64()) {
                self.stream_cache_creation_tokens = Some(v);
            }
            if let Some(v) = u.get("output_tokens").and_then(|v| v.as_u64()) {
                self.stream_output_tokens = Some(v);
            }
        }
        if let Some(u) = obj
            .get("usage")
            .or_else(|| obj.get("response").and_then(|r| r.get("usage")))
            .and_then(|u| u.as_object())
        {
            if u.contains_key("cache_read_input_tokens")
                || u.contains_key("cache_creation_input_tokens")
            {
                self.stream_usage_is_anthropic = true;
            } else if u.contains_key("prompt_tokens")
                || u.contains_key("prompt_tokens_details")
                || u.contains_key("input_tokens_details")
            {
                self.stream_usage_is_anthropic = false;
            }
            if let Some(v) = u
                .get("input_tokens")
                .or_else(|| u.get("prompt_tokens"))
                .and_then(|v| v.as_u64())
            {
                self.stream_input_tokens = Some(v);
            }
            if let Some(v) = u
                .get("cache_read_input_tokens")
                .or_else(|| {
                    u.get("prompt_tokens_details")
                        .and_then(|d| d.as_object())
                        .and_then(|d| d.get("cached_tokens"))
                })
                .or_else(|| {
                    u.get("input_tokens_details")
                        .and_then(|d| d.as_object())
                        .and_then(|d| d.get("cached_tokens"))
                })
                .and_then(|v| v.as_u64())
            {
                self.stream_cached_tokens = Some(v);
            }
            if let Some(v) = u.get("cache_creation_input_tokens").and_then(|v| v.as_u64()) {
                self.stream_cache_creation_tokens = Some(v);
            }
            if let Some(v) = u
                .get("output_tokens")
                .or_else(|| u.get("completion_tokens"))
                .and_then(|v| v.as_u64())
            {
                self.stream_output_tokens = Some(v);
            }
        }
    }

    pub fn feed(&mut self, chunk: &[u8]) {
        if self.is_stream {
            for &b in chunk {
                if b == b'\n' {
                    if !self.sse_line_overflow && !self.sse_line_buf.is_empty() {
                        let line = std::mem::take(&mut self.sse_line_buf);
                        self.inspect_sse_line(&line);
                    } else {
                        self.sse_line_buf.clear();
                    }
                    self.sse_line_overflow = false;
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
        let mut input = self.stream_input_tokens;
        let mut cached = self.stream_cached_tokens;
        let mut cache_creation = self.stream_cache_creation_tokens;
        let mut output = self.stream_output_tokens;
        let mut is_anthropic = self.stream_usage_is_anthropic;
        if !self.sse_line_overflow && !self.sse_line_buf.is_empty() {
            let mut probe = Self {
                is_stream: true,
                data: None,
                sse_line_buf: Vec::new(),
                sse_line_overflow: false,
                stream_input_tokens: input,
                stream_cached_tokens: cached,
                stream_cache_creation_tokens: cache_creation,
                stream_output_tokens: output,
                stream_usage_is_anthropic: is_anthropic,
                stream_model: self.stream_model.clone(),
                stream_refused: self.stream_refused,
                first_token_seen: self.first_token_seen,
                first_token_lost: self.first_token_lost,
                stream_delta_chunks: self.stream_delta_chunks,
            };
            probe.inspect_sse_line(&self.sse_line_buf);
            input = probe.stream_input_tokens;
            cached = probe.stream_cached_tokens;
            cache_creation = probe.stream_cache_creation_tokens;
            output = probe.stream_output_tokens;
            is_anthropic = probe.stream_usage_is_anthropic;
        }

        if input.is_none() && cached.is_none() && cache_creation.is_none() && output.is_none() {
            return base;
        }

        let mut merged = match base {
            Some(Value::Object(map)) => map,
            _ => Map::new(),
        };
        if !merged.contains_key("prompt_tokens") && !merged.contains_key("input_tokens") {
            if let Some(v) = input {
                merged.insert("input_tokens".to_string(), Value::from(v));
            }
        }
        let has_cached = merged
            .get("prompt_tokens_details")
            .and_then(|d| d.as_object())
            .and_then(|d| d.get("cached_tokens"))
            .is_some()
            || merged
                .get("input_tokens_details")
                .and_then(|d| d.as_object())
                .and_then(|d| d.get("cached_tokens"))
            .is_some()
            || merged.contains_key("cache_read_input_tokens");
        if !has_cached {
            if let Some(v) = cached {
                if is_anthropic {
                    merged.insert("cache_read_input_tokens".to_string(), Value::from(v));
                } else {
                    merged.insert(
                        "input_tokens_details".to_string(),
                        serde_json::json!({ "cached_tokens": v }),
                    );
                }
            }
        }
        if is_anthropic && !merged.contains_key("cache_creation_input_tokens") {
            if let Some(v) = cache_creation {
                merged.insert("cache_creation_input_tokens".to_string(), Value::from(v));
            }
        }
        if !merged.contains_key("completion_tokens") && !merged.contains_key("output_tokens") {
            if let Some(v) = output {
                merged.insert("output_tokens".to_string(), Value::from(v));
            }
        }
        if merged.is_empty() {
            None
        } else {
            Some(Value::Object(merged))
        }
    }

    pub fn response_model(&self) -> Option<String> {
        if let Some(ref m) = self.stream_model {
            return Some(m.clone());
        }
        if !self.is_stream {
            if let Some(buf) = self.data.as_deref() {
                if let Ok(Value::Object(obj)) = serde_json::from_slice::<Value>(buf) {
                    if let Some(m) = obj
                        .get("model")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        return Some(m.chars().take(128).collect());
                    }
                }
            }
        }
        None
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
        .or_else(|| {
            u.get("input_tokens_details")
                .and_then(|d| d.as_object())
                .and_then(|d| d.get("cached_tokens"))
        })
        .or_else(|| u.get("cache_read_input_tokens"))
        .and_then(|v| v.as_u64());
    let completion_tokens = u
        .get("completion_tokens")
        .or_else(|| u.get("output_tokens"))
        .and_then(|v| v.as_u64());
    (prompt_tokens, cached_tokens, completion_tokens)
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
    if is_anthropic_shape {
        let input = u.get("input_tokens").and_then(|v| v.as_u64()).unwrap_or(0);
        let cache_read = u
            .get("cache_read_input_tokens")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let cache_create = u
            .get("cache_creation_input_tokens")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let has_any_prompt = u.get("input_tokens").and_then(|v| v.as_u64()).is_some()
            || u.get("cache_read_input_tokens")
                .and_then(|v| v.as_u64())
                .is_some()
            || u.get("cache_creation_input_tokens")
                .and_then(|v| v.as_u64())
                .is_some();
        let total_pt = if has_any_prompt {
            Some(input.saturating_add(cache_read).saturating_add(cache_create))
        } else {
            raw_pt
        };
        return (total_pt, ct, ctok);
    }
    (raw_pt, ct, ctok)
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

/// Read a full `400` response body from upstream with `read_timeout` and `MAX_BUFFERED_400_BYTES` cap.
/// Returns `Buffered400::Truncated` if reading fails, exceeds the size cap, or fewer bytes arrive than `Content-Length`.
pub async fn read_buffered_400(
    headers: HeaderMap,
    mut body: Incoming,
    read_timeout: Duration,
) -> Buffered400 {
    let expected_len = headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    if expected_len.is_some_and(|cl| cl > MAX_BUFFERED_400_BYTES as u64) {
        return Buffered400::Truncated;
    }

    let mut collected = Vec::new();
    let deadline = crate::util::safe_tokio_deadline(read_timeout);

    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Buffered400::Truncated;
        }
        let rem = deadline - now;
        match tokio::time::timeout(rem, body.frame()).await {
            Ok(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    if collected.len().saturating_add(data.len()) > MAX_BUFFERED_400_BYTES {
                        return Buffered400::Truncated;
                    }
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
/// (including dynamic RFC 9110 `Connection:` tokens and upstream `X-DS41-Group`) and adding `X-DS41-Group`.
pub fn build_buffered_response(
    status: StatusCode,
    upstream_headers: &HeaderMap,
    backend_name: &str,
    body: Bytes,
    close_conn: bool,
) -> http::Response<ProxyBody> {
    let conn_hops = connection_hop_headers(upstream_headers);
    let mut builder = http::Response::builder().status(status);
    for (k, v) in upstream_headers {
        let lower = k.as_str().to_ascii_lowercase();
        if !is_hop_header(&lower) && !conn_hops.contains(&lower) && lower != "x-ds41-group" {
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

/// Start streaming `upstream_body` to the client via a `RelayBody`.
/// The returned `ProxyBody` yields `Err(RelayCutError)` if upstream fails or truncates before
/// `expected_len`, and invokes `on_finish` before releasing upstream resources.
#[allow(clippy::too_many_arguments)]
pub fn start_streaming_relay(
    router: Arc<Router>,
    backend: BackendSpec,
    upstream_headers: &HeaderMap,
    upstream_body: Incoming,
    upstream_conn: Option<tokio::task::JoinHandle<()>>,
    read_timeout: Duration,
    t0: f64,
    status: StatusCode,
    is_head: bool,
    on_finish: RelayFinalizeFn,
) -> http::Response<ProxyBody> {
    start_streaming_relay_with_progress(
        router,
        backend,
        upstream_headers,
        upstream_body,
        upstream_conn,
        read_timeout,
        t0,
        status,
        is_head,
        None,
        on_finish,
    )
}

/// Start streaming `upstream_body` with optional live progress updates.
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
    let expected_len = upstream_headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    let is_stream = upstream_headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.to_ascii_lowercase().contains("text/event-stream"))
        .unwrap_or(false);

    let conn_hops = connection_hop_headers(upstream_headers);
    let mut builder = http::Response::builder().status(status);
    for (k, v) in upstream_headers {
        let lower = k.as_str().to_ascii_lowercase();
        if !is_hop_header(&lower) && !conn_hops.contains(&lower) && lower != "x-ds41-group" {
            builder = builder.header(k, v);
        }
    }
    if is_head {
        if let Some(cl) = upstream_headers.get(http::header::CONTENT_LENGTH) {
            builder = builder.header(http::header::CONTENT_LENGTH, cl);
        }
    }
    if let Ok(hv) = HeaderValue::from_str(&backend.name) {
        builder = builder.header(HeaderName::from_static("x-ds41-group"), hv);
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
                    if let Some(data) = frame.data_ref() {
                        if !data.is_empty() {
                            bytes_from_upstream += data.len() as u64;
                            let now = router.now();
                            if ttfb_ms.is_none() {
                                ttfb_ms = Some((now - t0) * 1000.0);
                            }
                            tail.feed(data);
                            if is_stream && ttft_ms.is_none() && tail.has_first_token() {
                                ttft_ms = Some((now - t0) * 1000.0);
                            }
                            if let Some(ref mut cb) = on_progress {
                                let phase = if ttft_ms.is_some() {
                                    "generating"
                                } else {
                                    "prefilling"
                                };
                                let should_emit = phase != last_progress_phase
                                    || (now - last_progress_at) >= 0.25;
                                if should_emit {
                                    let gen_toks = tail.live_generated_tokens();
                                    let decode_tps = if let Some(ttft) = ttft_ms {
                                        let dec_s = (now - t0) - (ttft / 1000.0);
                                        if gen_toks >= 2 && dec_s >= 0.1 {
                                            Some(((gen_toks as f64 / dec_s) * 10.0).round() / 10.0)
                                        } else {
                                            None
                                        }
                                    } else {
                                        None
                                    };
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
                            enum SendOutcome {
                                Sent,
                                Cancelled,
                                TimedOut,
                            }
                            let send_res = tokio::select! {
                                biased;
                                _ = cancel_notify_c.notified() => SendOutcome::Cancelled,
                                res = tokio::time::timeout(read_timeout, tx.send(Ok(Frame::data(data.clone())))) => {
                                    match res {
                                        Ok(Ok(())) => SendOutcome::Sent,
                                        Ok(Err(_)) => SendOutcome::Cancelled,
                                        Err(_) => SendOutcome::TimedOut,
                                    }
                                }
                            };
                            match send_res {
                                SendOutcome::Sent => {}
                                SendOutcome::Cancelled => {
                                    client_gone = true;
                                    break;
                                }
                                SendOutcome::TimedOut => {
                                    // Stalled slow-reader client: mark cut_flag so RelayBody never emits
                                    // a false clean EOF if the client resumes later, and release guards now.
                                    cut_flag_c.store(true, Ordering::Release);
                                    client_gone = true;
                                    break;
                                }
                            }
                        }
                    } else if frame.is_trailers() {
                        // Ignore upstream trailers in HTTP/1.1 chunked relay.
                    }
                }
                Ok(Some(Err(_))) | Err(_) => {
                    was_cut = true;
                    router.cut(&backend.name);
                    cut_flag_c.store(true, Ordering::Release);
                    let cut_send_wait = read_timeout.min(Duration::from_secs(2));
                    tokio::select! {
                        biased;
                        _ = cancel_notify_c.notified() => {}
                        _ = tokio::time::timeout(cut_send_wait, tx.send(Err(RelayCutError))) => {}
                    }
                    break;
                }
                Ok(None) => {
                    if let Some(cl) = expected_len {
                        if bytes_from_upstream < cl {
                            was_cut = true;
                            router.cut(&backend.name);
                            cut_flag_c.store(true, Ordering::Release);
                            let cut_send_wait = read_timeout.min(Duration::from_secs(2));
                            tokio::select! {
                                biased;
                                _ = cancel_notify_c.notified() => {}
                                _ = tokio::time::timeout(cut_send_wait, tx.send(Err(RelayCutError))) => {}
                            }
                            break;
                        }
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
    ttft_ms: Option<f64>,
    dur_ms: f64,
    total_ms: f64,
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
    map.insert("ttft_ms".into(), ttft_ms.map(Value::from).unwrap_or(Value::Null));
    map.insert("dur_ms".into(), Value::from(dur_ms));
    map.insert("total_ms".into(), Value::from(total_ms));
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
        "users" | "home" | "tmp" | "var" | "opt" | "private" | "etc" | "usr" | "bin" | "git" | "root"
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
        .trim_matches(|c: char| matches!(c, '"' | '\'' | '`' | '(' | ')' | '[' | ']' | ',' | ';' | ':' | '.'))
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
    let mut best: Option<(usize, usize)> = None;
    for &label in CWD_LABELS {
        if let Some(pos) = lower.find(label) {
            let end = pos + label.len();
            if best.is_none_or(|(bp, _)| pos < bp) {
                best = Some((pos, end));
            }
        }
    }
    best.map(|(_, end)| end)
}

fn scan_path_token(s: &str) -> Option<&str> {
    let start = s.find('/')?;
    let rest = &s[start..];
    let end = rest
        .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '`' | ')' | ']' | '>' | '<' | ',' | ';' | '#'))
        .unwrap_or(rest.len());
    if end > 1 {
        Some(&rest[..end])
    } else {
        None
    }
}

fn slice_to_max_bytes(text: &str, max_bytes: usize) -> &str {
    if text.len() > max_bytes {
        let mut end = max_bytes;
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        &text[..end]
    } else {
        text
    }
}

fn extract_explicit_repo_from_text(text: &str) -> Option<String> {
    let slice = slice_to_max_bytes(text, MAX_REPO_SCAN_BYTES);
    let mut lines = slice.lines().peekable();
    while let Some(line) = lines.next() {
        let lower = line.to_ascii_lowercase();
        let Some(label_end) = find_cwd_label_end(&lower) else {
            continue;
        };
        if let Some(tok) = scan_path_token(&line[label_end..]) {
            if let Some(repo) = repo_from_path(tok) {
                return Some(repo);
            }
        }
        // Handle multi-line headers such as:
        // Active Workspaces:
        // - /Users/samuelreed/git/oss/mlx-router
        for _ in 0..3 {
            let Some(&next) = lines.peek() else {
                break;
            };
            let trimmed = next.trim();
            if trimmed.is_empty() {
                lines.next();
                continue;
            }
            if trimmed.starts_with('-') || trimmed.starts_with('*') || trimmed.starts_with('/') {
                let candidate = lines.next().unwrap_or("");
                if let Some(tok) = scan_path_token(candidate) {
                    if let Some(repo) = repo_from_path(tok) {
                        return Some(repo);
                    }
                }
            } else {
                break;
            }
        }
    }
    None
}

fn extract_git_path_repo_from_text(text: &str) -> Option<String> {
    let slice = slice_to_max_bytes(text, MAX_REPO_SCAN_BYTES);
    let mut offset = 0;
    while let Some(pos) = slice[offset..].find("/git/") {
        let abs = offset + pos;
        let line_start = slice[..abs].rfind('\n').map(|i| i + 1).unwrap_or(0);
        if let Some(tok) = scan_path_token(&slice[line_start..]) {
            if tok.contains("/git/") {
                if let Some(repo) = repo_from_path(tok) {
                    return Some(repo);
                }
            }
        }
        offset = abs + 5;
    }
    None
}

#[cfg(test)]
fn extract_repo_from_text(text: &str) -> Option<String> {
    extract_explicit_repo_from_text(text).or_else(|| extract_git_path_repo_from_text(text))
}

fn find_repo_in_value(
    val: &Value,
    extractor: fn(&str) -> Option<String>,
    budget: &mut usize,
) -> Option<String> {
    if *budget == 0 {
        return None;
    }
    match val {
        Value::String(s) => {
            let slice = slice_to_max_bytes(s, *budget);
            *budget = budget.saturating_sub(slice.len());
            extractor(slice)
        }
        Value::Array(arr) => {
            for item in arr {
                if *budget == 0 {
                    break;
                }
                if let Some(obj) = item.as_object() {
                    let btype = obj.get("type").and_then(Value::as_str).unwrap_or("");
                    if matches!(btype, "tool_result" | "tool_use" | "image" | "image_url") {
                        continue;
                    }
                    if let Some(t) = obj.get("text").and_then(Value::as_str) {
                        let slice = slice_to_max_bytes(t, *budget);
                        *budget = budget.saturating_sub(slice.len());
                        if let Some(repo) = extractor(slice) {
                            return Some(repo);
                        }
                    }
                } else if let Value::String(s) = item {
                    let slice = slice_to_max_bytes(s, *budget);
                    *budget = budget.saturating_sub(slice.len());
                    if let Some(repo) = extractor(slice) {
                        return Some(repo);
                    }
                }
            }
            None
        }
        _ => None,
    }
}

fn strip_xml_metadata_blocks(raw: &str) -> String {
    let mut out = raw.to_string();
    // Unwrap <USER_REQUEST>...</USER_REQUEST> when present so the inner user request wins
    if let Some(start) = out.find("<USER_REQUEST>") {
        let inner_start = start + "<USER_REQUEST>".len();
        if let Some(rel_end) = out[inner_start..].find("</USER_REQUEST>") {
            return out[inner_start..inner_start + rel_end].to_string();
        }
    }
    for &tag in SKIP_XML_BLOCKS {
        let open_pat = format!("<{tag}");
        let close_pat = format!("</{tag}>");
        loop {
            let lower = out.to_ascii_lowercase();
            let Some(s) = lower.find(&open_pat) else {
                break;
            };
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
            } else {
                // Unclosed metadata block: drop from tag start to end
                out.truncate(s);
                break;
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

fn collect_content_text(val: &Value, buf: &mut String, max_bytes: usize) {
    if buf.len() >= max_bytes {
        return;
    }
    match val {
        Value::String(s) => {
            if !buf.is_empty() {
                buf.push('\n');
            }
            let take = max_bytes.saturating_sub(buf.len());
            if s.len() <= take {
                buf.push_str(s);
            } else {
                let mut end = take;
                while end > 0 && !s.is_char_boundary(end) {
                    end -= 1;
                }
                buf.push_str(&s[..end]);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                if buf.len() >= max_bytes {
                    break;
                }
                if let Some(obj) = item.as_object() {
                    let btype = obj.get("type").and_then(Value::as_str).unwrap_or("");
                    if matches!(btype, "tool_result" | "tool_use" | "image" | "image_url") {
                        continue;
                    }
                    if let Some(t) = obj.get("text").and_then(Value::as_str) {
                        collect_content_text(&Value::String(t.to_string()), buf, max_bytes);
                    }
                } else if let Value::String(s) = item {
                    collect_content_text(&Value::String(s.clone()), buf, max_bytes);
                }
            }
        }
        _ => {}
    }
}

fn find_repo_in_context(
    obj: &Map<String, Value>,
    msgs: Option<&Vec<Value>>,
    extractor: fn(&str) -> Option<String>,
) -> Option<String> {
    let mut budget = MAX_REPO_SCAN_BYTES;
    if let Some(sys) = obj.get("system") {
        if let Some(repo) = find_repo_in_value(sys, extractor, &mut budget) {
            return Some(repo);
        }
    }
    if let Some(arr) = msgs {
        for m in arr {
            let Some(mobj) = m.as_object() else {
                continue;
            };
            let role = mobj.get("role").and_then(Value::as_str).unwrap_or("");
            if matches!(role, "system" | "developer") {
                if let Some(c) = mobj.get("content") {
                    if let Some(repo) = find_repo_in_value(c, extractor, &mut budget) {
                        return Some(repo);
                    }
                }
            }
        }
        let mut user_checked = 0usize;
        for m in arr {
            if user_checked >= 4 {
                break;
            }
            let Some(mobj) = m.as_object() else {
                continue;
            };
            if mobj.get("role").and_then(Value::as_str) != Some("user") {
                continue;
            }
            user_checked += 1;
            if let Some(c) = mobj.get("content") {
                if let Some(repo) = find_repo_in_value(c, extractor, &mut budget) {
                    return Some(repo);
                }
            }
        }
    }
    None
}

fn extract_conv_context(obj: &Map<String, Value>) -> (Option<String>, Option<String>, Option<u32>) {
    let msgs = obj
        .get("messages")
        .or_else(|| obj.get("input"))
        .and_then(Value::as_array);
    let turns = msgs.and_then(|a| if a.is_empty() { None } else { Some(a.len() as u32) });

    // Pass 1: explicit workspace/cwd headers across system, developer, and early user turns
    // before falling back to any /git/ path (which can match global skills like aim-configs).
    let repo = find_repo_in_context(obj, msgs, extract_explicit_repo_from_text)
        .or_else(|| find_repo_in_context(obj, msgs, extract_git_path_repo_from_text));

    let mut conv_title: Option<String> = None;
    if let Some(arr) = msgs {
        for m in arr {
            let Some(mobj) = m.as_object() else {
                continue;
            };
            let role = mobj.get("role").and_then(Value::as_str).unwrap_or("");
            if role != "user" {
                continue;
            }
            let Some(content) = mobj.get("content") else {
                continue;
            };
            let mut utext = String::new();
            collect_content_text(content, &mut utext, 8192);
            conv_title = clean_title_snippet(&utext, 84);
            if conv_title.is_some() {
                break;
            }
        }
    }

    (repo, conv_title, turns)
}

fn clean_meta_str(raw: Option<&str>, max_chars: usize) -> Option<String> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let cleaned: String = s
        .chars()
        .filter(|c| !c.is_control())
        .take(max_chars)
        .collect();
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

fn header_str<'a>(headers: &'a HeaderMap, names: &[&str]) -> Option<&'a str> {
    for &name in names {
        if let Some(v) = headers.get(name).and_then(|h| h.to_str().ok()) {
            if !v.trim().is_empty() {
                return Some(v);
            }
        }
    }
    None
}

/// Extract `(model, swarm, member, session_id)` from request headers and decoded JSON body.
pub fn extract_request_meta(
    headers: &HeaderMap,
    decoded_req: Option<&Value>,
    key_hash: Option<&str>,
) -> RequestMeta {
    let obj = decoded_req.and_then(Value::as_object);
    let meta_obj = obj
        .and_then(|o| o.get("metadata"))
        .and_then(Value::as_object);

    let model = clean_meta_str(
        obj.and_then(|o| o.get("model")).and_then(Value::as_str),
        128,
    );
    let swarm = clean_meta_str(
        header_str(headers, &[SWARM_ROOM_HEADER, "x-swarm"]).or_else(|| {
            meta_obj.and_then(|m| {
                m.get("swarm")
                    .or_else(|| m.get("swarm_room"))
                    .and_then(Value::as_str)
            })
        }),
        128,
    );
    let member = clean_meta_str(
        header_str(headers, &[SWARM_MEMBER_HEADER, "x-swarm-agent"]).or_else(|| {
            meta_obj.and_then(|m| {
                m.get("swarm_member")
                    .or_else(|| m.get("member"))
                    .and_then(Value::as_str)
            })
        }),
        64,
    );
    let session_id = clean_meta_str(
        header_str(headers, &[SESSION_ID_HEADER, SESSION_KEY_HEADER])
            .or_else(|| {
                meta_obj.and_then(|m| {
                    m.get("session_id")
                        .or_else(|| m.get("user_id"))
                        .and_then(Value::as_str)
                })
            })
            .or_else(|| {
                obj.and_then(|o| {
                    o.get("prompt_cache_key")
                        .or_else(|| o.get("user"))
                        .and_then(Value::as_str)
                })
            })
            .or(key_hash),
        128,
    );

    let (repo, conv_title, turns) = match obj {
        Some(o) => extract_conv_context(o),
        None => (None, None, None),
    };

    RequestMeta {
        model,
        swarm,
        member,
        session_id,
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
    if let Some(ref m) = meta.model {
        obj.insert("model".into(), Value::from(m.as_str()));
    }
    if let Some(ref sw) = meta.swarm {
        obj.insert("swarm".into(), Value::from(sw.as_str()));
    }
    if let Some(ref mb) = meta.member {
        obj.insert("member".into(), Value::from(mb.as_str()));
    }
    if let Some(ref sid) = meta.session_id {
        obj.insert("session_id".into(), Value::from(sid.as_str()));
    }
    if let Some(ref r) = meta.repo {
        obj.insert("repo".into(), Value::from(r.as_str()));
    }
    if let Some(ref t) = meta.conv_title {
        obj.insert("conv_title".into(), Value::from(t.as_str()));
    }
    if let Some(turns) = meta.turns {
        obj.insert("turns".into(), Value::from(turns));
    }
    if let Some(wh) = active_wh {
        obj.insert("active_wh".into(), Value::from(wh));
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
}
