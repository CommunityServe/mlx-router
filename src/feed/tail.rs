//! Bounded prompt_tail, UsageTail, SSE/JSON usage extraction, memory-refusal detection, and request parsing.

use std::borrow::Cow;

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use super::is_truthy;
use crate::util::{text_is_memory_refusal, MEMORY_REFUSAL_REASONS};

/// Default maximum character count retained by `prompt_tail`.
pub const PROMPT_TAIL_CHARS: usize = 500;
/// Header stamped on forwarded requests so backend `recent_requests` correlates with router rows.
pub const REQUEST_ID_HEADER: &str = "X-DS41-Request-Id";
/// Maximum SSE tail retained by `UsageTail` (8 KiB).
pub const USAGE_TAIL: usize = 8192;
/// Maximum buffered non-streaming response size retained by `UsageTail` (4 MiB).
pub const USAGE_BODY_MAX: usize = 4 * 1024 * 1024;
/// Maximum recursion depth walked by `prompt_tail`.
pub const TAIL_DEPTH: usize = 16;

fn obj_is_memory_refusal(obj: &Value) -> bool {
    let Some(map) = obj.as_object() else {
        return false;
    };
    let target = match map.get("error") {
        Some(Value::String(s)) => return text_is_memory_refusal(s),
        Some(Value::Object(err_map)) => err_map,
        _ if !map.contains_key("choices") => map,
        _ => return false,
    };
    let reason = target.get("reason").or_else(|| map.get("reason"));
    match reason.filter(|r| !r.is_null()) {
        Some(r) => r
            .as_str()
            .is_some_and(|r| MEMORY_REFUSAL_REASONS.contains(&r)),
        None => target
            .get("message")
            .and_then(Value::as_str)
            .is_some_and(text_is_memory_refusal),
    }
}

/// The JSON `data:` payloads of an SSE tail, newest first.
fn sse_json_rev(text: &str) -> impl Iterator<Item = Value> + '_ {
    text.lines()
        .rev()
        .filter_map(|line| serde_json::from_str(line.strip_prefix("data:")?.trim()).ok())
}

/// Return `true` when a backend response body or SSE tail indicates a GPU memory refusal.
pub fn is_memory_refusal(data: &[u8], is_stream: bool) -> bool {
    if is_stream {
        return sse_json_rev(&String::from_utf8_lossy(data)).any(|obj| obj_is_memory_refusal(&obj));
    }
    if let Ok(obj) = serde_json::from_slice::<Value>(data) {
        return obj_is_memory_refusal(&obj);
    }
    let text = String::from_utf8_lossy(data);
    text.contains("\"reason\":\"memory_refused\"") || text_is_memory_refusal(&text)
}

fn usage_object(doc: &Value) -> Option<Value> {
    doc.get("usage").filter(|u| u.is_object()).cloned()
}

fn extract_stream_usage(data: &[u8]) -> Option<Value> {
    sse_json_rev(&String::from_utf8_lossy(data)).find_map(|doc| usage_object(&doc))
}

/// Extract the `usage` JSON object from a buffered response body or SSE tail.
pub fn extract_usage(data: &[u8], is_stream: Option<bool>) -> Option<Value> {
    if is_stream == Some(true) {
        return extract_stream_usage(data);
    }
    match serde_json::from_slice::<Value>(data) {
        Ok(doc) => usage_object(&doc),
        Err(_) if is_stream.is_none() => extract_stream_usage(data),
        Err(_) => None,
    }
}

/// Bounded tail collector for extracting `usage` and memory refusals from relayed responses.
#[derive(Debug, Clone)]
pub struct UsageTail {
    is_stream: bool,
    data: Option<Vec<u8>>,
}

impl UsageTail {
    /// Create a new `UsageTail` for a streaming (`is_stream = true`) or buffered response.
    pub fn new(is_stream: bool) -> Self {
        Self {
            is_stream,
            data: Some(Vec::new()),
        }
    }

    /// Feed a chunk of response bytes, enforcing the 8 KiB stream tail or 4 MiB body cap.
    pub fn feed(&mut self, chunk: &[u8]) {
        let Some(buf) = self.data.as_mut() else {
            return;
        };
        if self.is_stream {
            buf.extend_from_slice(&chunk[chunk.len().saturating_sub(USAGE_TAIL)..]);
            buf.drain(..buf.len().saturating_sub(USAGE_TAIL));
        } else if buf.len().saturating_add(chunk.len()) > USAGE_BODY_MAX {
            self.data = None;
        } else {
            buf.extend_from_slice(chunk);
        }
    }

    /// Return the buffered bytes if not dropped due to exceeding `USAGE_BODY_MAX`.
    pub fn data(&self) -> Option<&[u8]> {
        self.data.as_deref()
    }

    /// Extract the `usage` object from the collected response tail, if present.
    pub fn usage(&self) -> Option<Value> {
        extract_usage(self.data()?, Some(self.is_stream))
    }

    /// Return `true` if the collected response tail indicates a GPU memory refusal.
    pub fn refused(&self) -> bool {
        self.data()
            .is_some_and(|buf| is_memory_refusal(buf, self.is_stream))
    }
}

/// Extract plain text from an OpenAI/Anthropic message `content` field.
pub fn text_of(content: Option<&Value>) -> String {
    match content {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|p| p.get("text")?.as_str())
            .collect(),
        _ => String::new(),
    }
}

/// Compute the deterministic SHA-256 sticky conversation key for a parsed request.
pub fn conversation_key_of(req: &Map<String, Value>, msgs: Option<&[Value]>) -> Option<String> {
    let seed = if let Some(list) = msgs {
        let system: String = list
            .iter()
            .filter(|m| m["role"] == "system")
            .map(|m| text_of(m.get("content")))
            .collect();
        let first_user = list
            .iter()
            .find(|m| m["role"] == "user")
            .map(|m| text_of(m.get("content")))
            .unwrap_or_default();
        format!("{system}\0{first_user}")
    } else {
        match req.get("prompt") {
            None => String::new(),
            Some(Value::String(s)) => s.chars().take(4096).collect(),
            Some(Value::Null) => "None".to_string(),
            Some(other) => other.to_string().chars().take(4096).collect(),
        }
    };
    if seed.trim_matches('\0').is_empty() {
        None
    } else {
        Some(hex::encode(Sha256::digest(seed.as_bytes())))
    }
}

/// Parse a request body and return `(sticky_key, messages, decoded_request)`.
pub fn parse_request(body: &[u8]) -> (Option<String>, Option<Vec<Value>>, Option<Value>) {
    let Ok(req) = serde_json::from_slice::<Value>(body) else {
        return (None, None, None);
    };
    let Some(map) = req.as_object() else {
        return (None, None, None);
    };
    let msgs_arr = map.get("messages").and_then(|v| v.as_array());
    let messages = msgs_arr
        .filter(|arr| arr.iter().all(|m| m.is_object()))
        .cloned();
    let key = conversation_key_of(map, msgs_arr.map(Vec::as_slice));
    (key, messages, Some(req))
}

/// Slice up to the last `max_chars` Unicode scalar values of `text` in `O(max_chars)` time.
fn tail_chars(text: &str, max_chars: usize) -> (&str, usize) {
    let mut start = text.len();
    let mut count = 0;
    for (idx, _) in text.char_indices().rev().take(max_chars) {
        start = idx;
        count += 1;
    }
    (&text[start..], count)
}

/// Text gathered back to front, keeping only the last `size` characters.
#[derive(Debug, Clone)]
pub struct TailText {
    size: usize,
    need: usize,
    pieces: Vec<String>,
}

impl TailText {
    /// Create a collector retaining up to `size` trailing characters.
    pub fn new(size: usize) -> Self {
        Self {
            size,
            need: size,
            pieces: Vec::new(),
        }
    }

    /// Configured maximum character capacity.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Remaining character budget before reaching `size`.
    pub fn need(&self) -> usize {
        self.need
    }

    /// Return `true` once `size` trailing characters have been gathered.
    pub fn full(&self) -> bool {
        self.need == 0
    }

    /// Prepend up to `self.need` trailing characters from `text` in `O(need)` time.
    pub fn add(&mut self, text: &str) {
        let (slice, taken) = tail_chars(text, self.need);
        if taken > 0 {
            self.pieces.push(slice.to_string());
            self.need -= taken;
        }
    }

    /// Assemble the collected trailing text in forward order.
    pub fn text(&self) -> String {
        self.pieces.iter().rev().map(String::as_str).collect()
    }
}

fn py_str(v: Option<&Value>) -> Cow<'_, str> {
    match v {
        None | Some(Value::Null) => Cow::Borrowed("None"),
        Some(Value::String(s)) => Cow::Borrowed(s.as_str()),
        Some(Value::Bool(true)) => Cow::Borrowed("True"),
        Some(Value::Bool(false)) => Cow::Borrowed("False"),
        Some(other) => Cow::Owned(other.to_string()),
    }
}

fn tail_json_items<'a, I>(items: I, tail: &mut TailText, depth: usize, close: &str, opening: &str)
where
    I: Iterator<Item = (Option<&'a str>, &'a Value)>,
{
    tail.add(close);
    for (i, (key, item)) in items.enumerate() {
        if tail.full() {
            return;
        }
        if i > 0 {
            tail.add(", ");
        }
        tail_json(item, tail, depth + 1);
        if let Some(k) = key {
            if !tail.full() {
                let (k_slice, _) = tail_chars(k, tail.need());
                let dumped = Value::from(k_slice).to_string();
                let (k_tail, _) = tail_chars(&dumped, tail.size());
                tail.add(&format!("{k_tail}: "));
            }
        }
        if tail.full() {
            return;
        }
    }
    tail.add(opening);
}

fn tail_json(v: &Value, tail: &mut TailText, depth: usize) {
    if tail.full() {
        return;
    }
    if depth >= TAIL_DEPTH {
        tail.add("…");
        return;
    }
    match v {
        Value::String(s) => {
            tail.add("\"");
            if tail.full() {
                return;
            }
            let (slice, _) = tail_chars(s, tail.need());
            let dumped = Value::from(slice).to_string();
            let inner = dumped
                .strip_prefix('"')
                .and_then(|x| x.strip_suffix('"'))
                .unwrap_or(&dumped);
            tail.add(inner);
            tail.add("\"");
        }
        Value::Object(map) => {
            tail_json_items(
                map.iter().rev().map(|(k, val)| (Some(k.as_str()), val)),
                tail,
                depth,
                "}",
                "{",
            );
        }
        Value::Array(arr) => {
            tail_json_items(arr.iter().rev().map(|val| (None, val)), tail, depth, "]", "[");
        }
        _ => tail.add(&v.to_string()),
    }
}

fn tail_value(v: &Value, tail: &mut TailText, depth: usize) {
    match v {
        Value::String(s) => tail.add(s),
        Value::Null => {}
        other => tail_json(other, tail, depth),
    }
}

/// `<tool_call NAME ARGS>`, written back to front.
fn tail_tool_call(name: Option<&Value>, args: Option<&Value>, tail: &mut TailText, depth: usize) {
    tail.add(">");
    if let Some(args) = args {
        tail_value(args, tail, depth);
    }
    tail.add(&format!("<tool_call {} ", py_str(name)));
}

fn tail_content_obj(map: &Map<String, Value>, tail: &mut TailText, depth: usize) {
    let kind = map.get("type").and_then(|v| v.as_str());
    match kind {
        Some("tool_use") | Some("function_call") => {
            let args = if kind == Some("tool_use") {
                "input"
            } else {
                "arguments"
            };
            tail_tool_call(map.get("name"), map.get(args), tail, depth + 1);
        }
        Some("function_call_output") => {
            if let Some(out) = map.get("output") {
                tail_value(out, tail, depth + 1);
            }
        }
        _ => {
            if let Some(Value::String(text)) = map.get("text") {
                tail.add(text);
            } else {
                tail_content(map.get("content"), tail, depth + 1);
            }
        }
    }
}

fn tail_content(content: Option<&Value>, tail: &mut TailText, depth: usize) {
    let Some(content) = content else {
        return;
    };
    if tail.full() || depth >= TAIL_DEPTH {
        return;
    }
    match content {
        Value::String(s) => tail.add(s),
        Value::Array(parts) => {
            for part in parts.iter().rev() {
                tail_content(Some(part), tail, depth + 1);
                if tail.full() {
                    return;
                }
            }
        }
        Value::Object(map) => tail_content_obj(map, tail, depth),
        _ => {}
    }
}

fn tail_message(m: &Map<String, Value>, tail: &mut TailText) {
    if let Some(Value::Array(calls)) = m.get("tool_calls") {
        for c in calls.iter().rev() {
            if tail.full() {
                return;
            }
            if let Some(call) = c.get("function").and_then(Value::as_object) {
                tail_tool_call(call.get("name"), call.get("arguments"), tail, 1);
            }
        }
    }
    let kind = m.get("type").and_then(|v| v.as_str());
    if kind == Some("function_call") || kind == Some("function_call_output") {
        tail_content_obj(m, tail, 0);
        tail.add(if kind == Some("function_call") {
            "[assistant] "
        } else {
            "[tool] "
        });
        return;
    }
    tail_content(m.get("content"), tail, 0);
    tail.add(&format!("[{}] ", py_str(m.get("role"))));
}

enum PromptItem<'a> {
    Message(&'a Map<String, Value>),
    Content(&'static str, &'a Value),
}

/// Return the last `limit` characters of a request's prompt, walked back to front in `O(limit)` time.
pub fn prompt_tail(req: &Value, limit: usize) -> Option<String> {
    let map = req.as_object()?;
    let mut tail = TailText::new(limit);
    let mut items: Vec<PromptItem<'_>> = Vec::new();
    for field in ["system", "instructions"] {
        let system = map.get(field).filter(|v| is_truthy(v));
        items.extend(system.map(|v| PromptItem::Content("system", v)));
    }
    for field in ["messages", "input"] {
        match map.get(field) {
            Some(Value::Array(arr)) => items.extend(arr.iter().map(|m| {
                m.as_object()
                    .map_or(PromptItem::Content("text", m), PromptItem::Message)
            })),
            Some(v) if is_truthy(v) => items.push(PromptItem::Content("user", v)),
            _ => {}
        }
    }
    let prompt = map.get("prompt").filter(|v| is_truthy(v));
    items.extend(prompt.map(|v| PromptItem::Content("text", v)));
    for (i, item) in items.iter().rev().enumerate() {
        if i > 0 {
            tail.add("\n");
        }
        match item {
            PromptItem::Message(mo) => tail_message(mo, &mut tail),
            PromptItem::Content(kind, v) => {
                tail_content(Some(v), &mut tail, 0);
                if *kind != "text" {
                    tail.add(&format!("[{kind}] "));
                }
            }
        }
        if tail.full() {
            break;
        }
    }
    let out = tail.text();
    (!out.is_empty()).then_some(out)
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use serde_json::json;

    use super::*;

    #[test]
    fn constants_match_v1() {
        assert_eq!(PROMPT_TAIL_CHARS, 500);
        assert_eq!(REQUEST_ID_HEADER, "X-DS41-Request-Id");
        assert_eq!(USAGE_TAIL, 8192);
        assert_eq!(USAGE_BODY_MAX, 4 * 1024 * 1024);
        assert_eq!(TAIL_DEPTH, 16);
    }

    #[test]
    fn tail_chars_utf8_safe() {
        let s = "hello 😀🎉 world";
        assert_eq!(tail_chars(s, 0), ("", 0));
        assert_eq!(tail_chars(s, 5), ("world", 5));
        assert_eq!(tail_chars(s, 7), ("🎉 world", 7));
        assert_eq!(tail_chars(s, 8), ("😀🎉 world", 8));
        assert_eq!(tail_chars(s, 100), (s, 14));
    }

    #[test]
    fn case_11_prompt_tail_openai_and_anthropic() {
        let mut long_user = String::new();
        for i in 0..400 {
            long_user.push_str(&format!("w{i:04} "));
        }
        let payload = json!({
            "messages": [
                {"role": "system", "content": "SYS-PROMPT"},
                {"role": "assistant", "content": null, "tool_calls": [
                    {"function": {"name": "read_file", "arguments": "{\"path\": \"a.py\"}"}}
                ]},
                {"role": "tool", "content": "tool says hi"},
                {"role": "user", "content": [{"type": "text", "text": long_user}]}
            ]
        });
        let tail = prompt_tail(&payload, PROMPT_TAIL_CHARS).unwrap();
        assert_eq!(tail.chars().count(), 500);
        let full = format!("[user] {long_user}");
        assert_eq!(tail, tail_chars(&full, 500).0);

        let short = json!({
            "messages": [
                {"role": "system", "content": "SYS-PROMPT"},
                {"role": "assistant", "content": null, "tool_calls": [
                    {"function": {"name": "read_file", "arguments": "{\"path\": \"a.py\"}"}}
                ]},
                {"role": "tool", "content": "tool says hi"},
                {"role": "user", "content": "short q"}
            ]
        });
        assert_eq!(
            prompt_tail(&short, PROMPT_TAIL_CHARS).unwrap(),
            "[system] SYS-PROMPT\n[assistant] <tool_call read_file {\"path\": \"a.py\"}>\n[tool] tool says hi\n[user] short q"
        );

        let anth = json!({
            "system": [{"type": "text", "text": "ANTH-SYS"}],
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "tool_result", "content": [{"type": "text", "text": "RESULT-TEXT"}]},
                    {"type": "text", "text": "and then?"}
                ]
            }]
        });
        assert_eq!(
            prompt_tail(&anth, PROMPT_TAIL_CHARS).unwrap(),
            "[system] ANTH-SYS\n[user] RESULT-TEXTand then?"
        );
    }

    #[test]
    fn case_12_too_deep_json_and_tail_depth_16() {
        let deep = format!("{}{}", "[".repeat(5000), "]".repeat(5000));
        assert_eq!(parse_request(deep.as_bytes()), (None, None, None));
        assert_eq!(parse_request(b"not-json"), (None, None, None));
        assert_eq!(parse_request(b"[1, 2]"), (None, None, None));

        // Build 30-level nested array via Value without hitting serde_json's parse limit
        let mut nested = json!("deep");
        for _ in 0..30 {
            nested = json!([nested]);
        }
        let mid = json!({
            "messages": [
                {"role": "user", "content": nested},
                {"role": "user", "content": "mid-deep tail"}
            ]
        });
        assert_eq!(
            prompt_tail(&mid, PROMPT_TAIL_CHARS).unwrap(),
            "[user] \n[user] mid-deep tail"
        );

        // Structured tool input deeper than TAIL_DEPTH (16) truncates with ellipsis
        let mut deep_obj = json!("leaf");
        for i in 0..20 {
            deep_obj = json!({ format!("k{i}"): deep_obj });
        }
        let tool_req = json!({
            "messages": [{
                "role": "assistant",
                "content": [{"type": "tool_use", "name": "deep", "input": deep_obj}]
            }]
        });
        let tool_tail = prompt_tail(&tool_req, PROMPT_TAIL_CHARS).unwrap();
        assert!(tool_tail.contains('…'));
    }

    #[test]
    fn case_13_responses_api_and_structured_tool_inputs() {
        let resp_body = json!({
            "instructions": "USE-THIS",
            "input": [
                {"role": "user", "content": [{"type": "input_text", "text": "HELLO"}]},
                {"role": "assistant", "content": [{"type": "output_text", "text": "ANSWER"}]},
                {"type": "function_call", "name": "grep", "arguments": "{\"q\": \"x\"}"},
                {"type": "function_call_output", "output": "found it"}
            ]
        });
        assert_eq!(
            prompt_tail(&resp_body, PROMPT_TAIL_CHARS).unwrap(),
            "[system] USE-THIS\n[user] HELLO\n[assistant] ANSWER\n[assistant] <tool_call grep {\"q\": \"x\"}>\n[tool] found it"
        );

        let cmd = format!("{}ENDMARKER", "a".repeat(600));
        let anth_long = json!({
            "messages": [{
                "role": "assistant",
                "content": [{"type": "tool_use", "name": "bash", "input": {"command": cmd}}]
            }]
        });
        let long_tail = prompt_tail(&anth_long, PROMPT_TAIL_CHARS).unwrap();
        assert_eq!(long_tail.chars().count(), 500);
        assert!(long_tail.ends_with("ENDMARKER\"}>"));

        let cases = [
            json!({"paths": ["ab", "cd"]}),
            json!({"paths": ["a", "bcd"]}),
            json!({"a": {"b": "c"}}),
            json!({"a": null, "b": "c"}),
            json!({"q": "say \"hi\"\n"}),
        ];
        for (i, inp) in cases.iter().enumerate() {
            let req = json!({
                "messages": [{
                    "role": "assistant",
                    "content": [{"type": "tool_use", "name": format!("t{i}"), "input": inp}]
                }]
            });
            // Build Python-equivalent json.dumps with ", " and ": "
            let want = match i {
                0 => "[assistant] <tool_call t0 {\"paths\": [\"ab\", \"cd\"]}>",
                1 => "[assistant] <tool_call t1 {\"paths\": [\"a\", \"bcd\"]}>",
                2 => "[assistant] <tool_call t2 {\"a\": {\"b\": \"c\"}}>",
                3 => "[assistant] <tool_call t3 {\"a\": null, \"b\": \"c\"}>",
                4 => "[assistant] <tool_call t4 {\"q\": \"say \\\"hi\\\"\\n\"}>",
                _ => unreachable!(),
            };
            assert_eq!(prompt_tail(&req, PROMPT_TAIL_CHARS).unwrap(), want);
        }
    }

    #[test]
    fn case_14_prompt_tail_bounded_20mb_under_10ms() {
        let parts: Vec<Value> = (0..1000)
            .map(|i| json!({"type": "text", "text": format!("p{i:04}{}", "x".repeat(20_000))}))
            .collect();
        let req = json!({"messages": [{"role": "user", "content": parts}]});
        let t0 = Instant::now();
        let tail = prompt_tail(&req, PROMPT_TAIL_CHARS).unwrap();
        assert!(t0.elapsed().as_millis() < 10);
        assert!(tail.ends_with(&"x".repeat(20)));
        assert_eq!(tail.chars().count(), 500);

        assert_eq!(
            prompt_tail(&json!({"messages": [{"role": "user", "content": "hi"}], "prompt": null}), PROMPT_TAIL_CHARS).unwrap(),
            "[user] hi"
        );

        let mut big_str = "A".repeat(20 * 1024 * 1024);
        big_str.push_str("TAIL_END_MARKER");
        let big_req = json!({"messages": [{"role": "user", "content": big_str}]});
        let t1 = Instant::now();
        let big_tail = prompt_tail(&big_req, PROMPT_TAIL_CHARS).unwrap();
        let elapsed = t1.elapsed();
        assert_eq!(big_tail.chars().count(), 500);
        assert!(big_tail.ends_with("TAIL_END_MARKER"));
        assert!(elapsed.as_millis() < 10, "took {:?}", elapsed);

        // UTF-8 multibyte 20 MB tail slicing
        let mut utf8_big = "😀".repeat(5 * 1024 * 1024);
        utf8_big.push_str("END_UTF8");
        let utf8_req = json!({"messages": [{"role": "user", "content": utf8_big}]});
        let t2 = Instant::now();
        let utf8_tail = prompt_tail(&utf8_req, PROMPT_TAIL_CHARS).unwrap();
        assert!(t2.elapsed().as_millis() < 10);
        assert_eq!(utf8_tail.chars().count(), 500);
        assert!(utf8_tail.ends_with("END_UTF8"));

        // Structured tool_use with huge value
        for room in 480..500 {
            let big = json!({
                "messages": [{
                    "role": "assistant",
                    "content": [{
                        "type": "tool_use",
                        "name": "t",
                        "input": {"a": "x".repeat(1_000_000), "z": "y".repeat(room)}
                    }]
                }]
            });
            assert_eq!(prompt_tail(&big, PROMPT_TAIL_CHARS).unwrap().chars().count(), 500);
        }

        // Custom limit and edge cases
        assert_eq!(
            prompt_tail(&json!({"messages": [{"role": "user", "content": "abcdefghij"}]}), 5).unwrap(),
            "fghij"
        );
        assert_eq!(prompt_tail(&json!("not-a-dict"), PROMPT_TAIL_CHARS), None);
        assert_eq!(prompt_tail(&json!({}), PROMPT_TAIL_CHARS), None);
        assert_eq!(prompt_tail(&json!({"prompt": "hi"}), 0), None);
    }

    #[test]
    fn extract_usage_and_usage_tail_cases() {
        let plain = json!({"usage": {"prompt_tokens": 10, "completion_tokens": 5}}).to_string();
        assert_eq!(
            extract_usage(plain.as_bytes(), None),
            Some(json!({"prompt_tokens": 10, "completion_tokens": 5}))
        );
        let sse = b"data: {\"choices\":[]}\n\ndata: {\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2}}\n\n";
        assert_eq!(
            extract_usage(sse, None),
            Some(json!({"prompt_tokens": 3, "completion_tokens": 2}))
        );
        assert_eq!(extract_usage(b"", None), None);
        assert_eq!(extract_usage(b"not json", None), None);

        // Non-stream UsageTail
        let mut tail = UsageTail::new(false);
        let body = json!({
            "group": "A",
            "usage": {"prompt_tokens": 23, "completion_tokens": 9, "prompt_tokens_details": {"cached_tokens": 11}}
        })
        .to_string();
        tail.feed(&body.as_bytes()[..15]);
        tail.feed(&body.as_bytes()[15..]);
        assert_eq!(
            tail.usage(),
            Some(json!({"prompt_tokens": 23, "completion_tokens": 9, "prompt_tokens_details": {"cached_tokens": 11}}))
        );
        assert!(!tail.refused());

        // Non-stream absent usage
        let mut absent = UsageTail::new(false);
        absent.feed(b"{\"group\":\"A\",\"ok\":true}");
        assert_eq!(absent.usage(), None);
        assert!(!absent.refused());

        // Non-stream exceeding 4 MiB drops buffer
        let mut oversized = UsageTail::new(false);
        oversized.feed(&vec![b'x'; USAGE_BODY_MAX + 1]);
        assert!(oversized.data().is_none());
        assert_eq!(oversized.usage(), None);
        assert!(!oversized.refused());

        // SSE stream keeps only 8 KiB tail
        let mut stream_tail = UsageTail::new(true);
        let filler = format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"{}\"}}}}]}}\n\n", "a".repeat(200));
        for _ in 0..(USAGE_TAIL / filler.len() + 10) {
            stream_tail.feed(filler.as_bytes());
        }
        stream_tail.feed(b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":31,\"completion_tokens\":7,\"prompt_tokens_details\":{\"cached_tokens\":12}}}\n\n");
        stream_tail.feed(b"data: [DONE]\n\n");
        assert!(stream_tail.data().unwrap().len() <= USAGE_TAIL);
        assert_eq!(
            stream_tail.usage(),
            Some(json!({"prompt_tokens": 31, "completion_tokens": 7, "prompt_tokens_details": {"cached_tokens": 12}}))
        );
        assert!(!stream_tail.refused());

        // Memory refusals
        let mut t1 = UsageTail::new(false);
        t1.feed(json!({"error": {"reason": "memory_refused", "message": "oom"}}).to_string().as_bytes());
        assert!(t1.refused());

        let mut t2 = UsageTail::new(false);
        t2.feed(json!({"error": "model does not fit in GPU memory"}).to_string().as_bytes());
        assert!(t2.refused());

        let mut t3 = UsageTail::new(true);
        t3.feed(b"data: {\"error\":{\"reason\":\"no_memory\"}}\n\n");
        assert!(t3.refused());

        let mut t4 = UsageTail::new(false);
        t4.feed(json!({"choices": [{"message": {"content": "does not fit in GPU memory"}}]}).to_string().as_bytes());
        assert!(!t4.refused());
    }

    #[test]
    fn parse_request_variants() {
        let b1 = json!({"messages": [{"role": "system", "content": "S"}, {"role": "user", "content": "U"}]}).to_string();
        let b2 = json!({"messages": [{"role": "system", "content": "S"}, {"role": "user", "content": "U"}]}).to_string();
        let b3 = json!({"messages": [{"role": "system", "content": "S"}, {"role": "user", "content": "U2"}]}).to_string();
        let (k1, m1, _) = parse_request(b1.as_bytes());
        let (k2, _, _) = parse_request(b2.as_bytes());
        let (k3, _, _) = parse_request(b3.as_bytes());
        assert!(k1.is_some());
        assert_eq!(k1, k2);
        assert_ne!(k1, k3);
        assert_eq!(m1.unwrap().len(), 2);

        let bp = json!({"prompt": "complete this"}).to_string();
        let (kp, mp, rp) = parse_request(bp.as_bytes());
        assert!(kp.is_some());
        assert!(mp.is_none());
        assert_eq!(rp.unwrap()["prompt"], "complete this");

        let be = json!({"messages": []}).to_string();
        let (ke, me, _) = parse_request(be.as_bytes());
        assert!(ke.is_none());
        assert_eq!(me, Some(vec![]));
    }
}
