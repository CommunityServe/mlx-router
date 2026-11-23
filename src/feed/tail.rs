//! Bounded prompt_tail, UsageTail, SSE/JSON usage extraction, memory-refusal detection, and request parsing.

use std::borrow::Cow;

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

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

const MEMORY_REFUSAL_REASONS: [&str; 3] = ["memory_refused", "no_memory", "import_no_room"];

fn text_is_memory_refusal(text: &str) -> bool {
    text.contains("does not fit in GPU memory")
        || (text.contains("requires ~") && text.contains("GPU memory but only"))
}

fn obj_is_memory_refusal(obj: &Value) -> bool {
    let Some(map) = obj.as_object() else {
        return false;
    };
    let err = map.get("error");
    if let Some(Value::String(s)) = err {
        return text_is_memory_refusal(s);
    }
    let target = match err {
        Some(Value::Object(err_map)) => err_map,
        _ if !map.contains_key("choices") => map,
        _ => return false,
    };
    let reason_val = if target.contains_key("reason") {
        target.get("reason")
    } else {
        map.get("reason")
    };
    if let Some(rv) = reason_val {
        if !rv.is_null() {
            return rv
                .as_str()
                .is_some_and(|r| MEMORY_REFUSAL_REASONS.contains(&r));
        }
    }
    target
        .get("message")
        .and_then(|v| v.as_str())
        .is_some_and(text_is_memory_refusal)
}

/// Return `true` when a backend response body or SSE tail indicates a GPU memory refusal.
pub fn is_memory_refusal(data: &[u8], is_stream: bool) -> bool {
    if data.is_empty() {
        return false;
    }
    if is_stream {
        let text = String::from_utf8_lossy(data);
        for line in text.lines().rev() {
            let Some(rest) = line.strip_prefix("data:") else {
                continue;
            };
            let payload = rest.trim();
            if let Ok(obj) = serde_json::from_str::<Value>(payload) {
                if obj_is_memory_refusal(&obj) {
                    return true;
                }
            }
        }
        return false;
    }
    if let Ok(obj) = serde_json::from_slice::<Value>(data) {
        return obj_is_memory_refusal(&obj);
    }
    let text = String::from_utf8_lossy(data);
    text.contains("\"reason\":\"memory_refused\"") || text_is_memory_refusal(&text)
}

fn extract_stream_usage(data: &[u8]) -> Option<Value> {
    let text = String::from_utf8_lossy(data);
    for line in text.lines().rev() {
        let Some(rest) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = rest.trim();
        let Ok(Value::Object(map)) = serde_json::from_str::<Value>(payload) else {
            continue;
        };
        if let Some(usage @ Value::Object(_)) = map.get("usage") {
            return Some(usage.clone());
        }
    }
    None
}

/// Extract the `usage` JSON object from a buffered response body or SSE tail.
pub fn extract_usage(data: &[u8], is_stream: Option<bool>) -> Option<Value> {
    if data.is_empty() {
        return None;
    }
    if is_stream == Some(true) {
        return extract_stream_usage(data);
    }
    match serde_json::from_slice::<Value>(data) {
        Ok(Value::Object(map)) => map.get("usage").filter(|v| v.is_object()).cloned(),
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
            if chunk.len() >= USAGE_TAIL {
                buf.clear();
                buf.extend_from_slice(&chunk[chunk.len() - USAGE_TAIL..]);
            } else {
                buf.extend_from_slice(chunk);
                if buf.len() > USAGE_TAIL {
                    let drop_len = buf.len() - USAGE_TAIL;
                    buf.drain(..drop_len);
                }
            }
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
        let buf = self.data.as_deref()?;
        extract_usage(buf, Some(self.is_stream))
    }

    /// Return `true` if the collected response tail indicates a GPU memory refusal.
    pub fn refused(&self) -> bool {
        let Some(buf) = self.data.as_deref() else {
            return false;
        };
        is_memory_refusal(buf, self.is_stream)
    }
}

/// Extract plain text from an OpenAI/Anthropic message `content` field.
pub fn text_of(content: Option<&Value>) -> String {
    match content {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(parts)) => {
            let mut out = String::new();
            for p in parts {
                if let Some(t) = p.as_object().and_then(|m| m.get("text")).and_then(|v| v.as_str()) {
                    out.push_str(t);
                }
            }
            out
        }
        _ => String::new(),
    }
}

/// Compute the deterministic SHA-256 sticky conversation key for a parsed request.
pub fn conversation_key_of(req: &Map<String, Value>, msgs: Option<&[Value]>) -> Option<String> {
    let seed = if let Some(list) = msgs {
        let mut system = String::new();
        let mut first_user = String::new();
        let mut found_user = false;
        for m in list {
            let Some(mo) = m.as_object() else {
                continue;
            };
            let role = mo.get("role").and_then(|r| r.as_str());
            if role == Some("system") {
                system.push_str(&text_of(mo.get("content")));
            } else if !found_user && role == Some("user") {
                first_user = text_of(mo.get("content"));
                found_user = true;
            }
        }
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
    if max_chars == 0 || text.is_empty() {
        return ("", 0);
    }
    let bytes = text.as_bytes();
    let mut count = 0usize;
    let mut idx = bytes.len();
    while idx > 0 {
        idx -= 1;
        if (bytes[idx] & 0xC0) != 0x80 {
            count += 1;
            if count == max_chars {
                return (&text[idx..], count);
            }
        }
    }
    (text, count)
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
        if self.need > 0 && !text.is_empty() {
            let (slice, taken) = tail_chars(text, self.need);
            if !slice.is_empty() {
                self.pieces.push(slice.to_string());
                self.need = self.need.saturating_sub(taken);
            }
        }
    }

    /// Assemble the collected trailing text in forward order.
    pub fn text(&self) -> String {
        let total_bytes: usize = self.pieces.iter().map(String::len).sum();
        let mut out = String::with_capacity(total_bytes);
        for piece in self.pieces.iter().rev() {
            out.push_str(piece);
        }
        out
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

fn is_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|x| x != 0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(m) => !m.is_empty(),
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
                let dumped = serde_json::to_string(k_slice).unwrap_or_else(|_| "\"\"".to_string());
                let (k_tail, _) = tail_chars(&dumped, tail.size());
                let mut key_prefix = String::with_capacity(k_tail.len() + 2);
                key_prefix.push_str(k_tail);
                key_prefix.push_str(": ");
                tail.add(&key_prefix);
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
            let dumped = serde_json::to_string(slice).unwrap_or_else(|_| "\"\"".to_string());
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
        _ => {
            if let Ok(s) = serde_json::to_string(v) {
                tail.add(&s);
            }
        }
    }
}

fn tail_value(v: &Value, tail: &mut TailText, depth: usize) {
    match v {
        Value::String(s) => tail.add(s),
        Value::Null => {}
        other => tail_json(other, tail, depth),
    }
}

fn tail_content_obj(map: &Map<String, Value>, tail: &mut TailText, depth: usize) {
    let kind = map.get("type").and_then(|v| v.as_str());
    match kind {
        Some("tool_use") | Some("function_call") => {
            tail.add(">");
            let args = if kind == Some("tool_use") {
                map.get("input")
            } else {
                map.get("arguments")
            };
            if let Some(a) = args {
                tail_value(a, tail, depth + 1);
            }
            tail.add(&format!("<tool_call {} ", py_str(map.get("name"))));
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
            if let Some(fn_obj) = c
                .as_object()
                .and_then(|co| co.get("function"))
                .and_then(|f| f.as_object())
            {
                tail.add(">");
                if let Some(args) = fn_obj.get("arguments") {
                    tail_value(args, tail, 1);
                }
                tail.add(&format!("<tool_call {} ", py_str(fn_obj.get("name"))));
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
    if limit == 0 {
        return None;
    }
    let mut tail = TailText::new(limit);
    let mut items: Vec<PromptItem<'_>> = Vec::new();
    for field in ["system", "instructions"] {
        if let Some(v) = map.get(field).filter(|v| is_truthy(v)) {
            items.push(PromptItem::Content("system", v));
        }
    }
    for field in ["messages", "input"] {
        if let Some(v) = map.get(field) {
            if let Some(arr) = v.as_array() {
                for m in arr {
                    if let Some(mo) = m.as_object() {
                        items.push(PromptItem::Message(mo));
                    } else {
                        items.push(PromptItem::Content("text", m));
                    }
                }
            } else if is_truthy(v) {
                items.push(PromptItem::Content("user", v));
            }
        }
    }
    if let Some(v) = map.get("prompt").filter(|v| is_truthy(v)) {
        items.push(PromptItem::Content("text", v));
    }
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
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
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
