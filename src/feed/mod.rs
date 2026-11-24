//! Request log, live request feed, usage extraction, bounded prompt tails, auth, and direct rows.

pub mod auth;
pub mod direct;
pub mod tail;

use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use crate::types::{unix_now_s, FeedSnapshot};

/// Maximum finished entries retained in `RequestFeed`.
pub const FEED_MAX: usize = 1000;
/// Default number of recent rows returned by `RequestFeed::snapshot`.
pub const FEED_DEFAULT_LIMIT: usize = 200;
/// Maximum bytes read from the tail of each JSONL file when seeding `RequestFeed`.
pub const FEED_SEED_BYTES: usize = 1 << 20;

#[derive(Debug)]
struct RequestLogState {
    lines: u64,
    errors: u64,
}

/// Thread-safe JSONL request log with atomic `.1` size rotation and `0600` file permissions.
#[derive(Debug)]
pub struct RequestLog {
    path: PathBuf,
    max_bytes: f64,
    state: Mutex<RequestLogState>,
}

impl RequestLog {
    /// Create a new `RequestLog` writing to `path` and rotating to `<path>.1` above `max_mb` MiB.
    pub fn new(path: impl Into<PathBuf>, max_mb: f64) -> Self {
        Self {
            path: path.into(),
            max_bytes: max_mb * 1024.0 * 1024.0,
            state: Mutex::new(RequestLogState {
                lines: 0,
                errors: 0,
            }),
        }
    }

    /// Append a JSON value as a single compact JSONL line, rotating when needed.
    pub fn write(&self, entry: &Value) {
        let Ok(mut line) = serde_json::to_vec(entry) else {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.errors += 1;
            return;
        };
        line.push(b'\n');

        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if self.write_locked(&line).is_ok() {
            st.lines += 1;
        } else {
            st.errors += 1;
        }
    }

    fn write_locked(&self, line: &[u8]) -> std::io::Result<()> {
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let size = match fs::metadata(&self.path) {
            Ok(meta) => meta.len() as f64,
            Err(e) if e.kind() == ErrorKind::NotFound => 0.0,
            Err(e) => return Err(e),
        };
        if size > self.max_bytes {
            let mut rotated = OsString::from(self.path.as_os_str());
            rotated.push(".1");
            fs::rename(&self.path, Path::new(&rotated))?;
        }
        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&self.path)?;
        file.write_all(line)
    }

    /// Return `{path, lines, errors}` counters for `/stats.json`.
    pub fn stats(&self) -> Value {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        json!({
            "path": self.path.to_string_lossy(),
            "lines": st.lines,
            "errors": st.errors,
        })
    }
}

#[derive(Debug)]
struct RequestFeedState {
    recent: VecDeque<Value>,
    inflight: HashMap<String, Value>,
    seeded: usize,
}

/// Thread-safe in-flight and recent request feed served by `/requests.json`.
pub struct RequestFeed {
    max_size: usize,
    clock: Arc<dyn Fn() -> f64 + Send + Sync>,
    state: Mutex<RequestFeedState>,
}

impl std::fmt::Debug for RequestFeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestFeed")
            .field("max_size", &self.max_size)
            .finish()
    }
}

impl Default for RequestFeed {
    fn default() -> Self {
        Self::new(FEED_MAX)
    }
}

impl RequestFeed {
    /// Create a `RequestFeed` retaining up to `size` recent finished entries.
    pub fn new(size: usize) -> Self {
        Self::with_clock(size, Arc::new(unix_now_s))
    }

    /// Create a `RequestFeed` with a custom clock function (for deterministic tests).
    pub fn with_clock(size: usize, clock: Arc<dyn Fn() -> f64 + Send + Sync>) -> Self {
        Self {
            max_size: size,
            clock,
            state: Mutex::new(RequestFeedState {
                recent: VecDeque::with_capacity(size.min(FEED_MAX)),
                inflight: HashMap::new(),
                seeded: 0,
            }),
        }
    }

    /// Register an in-flight request row keyed by `rid`.
    pub fn begin(&self, rid: impl AsRef<str>, row: Value) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.inflight.insert(rid.as_ref().to_string(), row);
    }

    /// Merge fields from `fields` (when it is a JSON object) into an active in-flight row.
    pub fn update(&self, rid: impl AsRef<str>, fields: Value) {
        let Value::Object(updates) = fields else {
            return;
        };
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(Value::Object(row)) = st.inflight.get_mut(rid.as_ref()) {
            for (k, v) in updates {
                row.insert(k, v);
            }
        }
    }

    /// Move a finished request from `inflight` into the bounded `recent` ring buffer.
    pub fn finish(&self, rid: impl AsRef<str>, entry: Value) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.inflight.remove(rid.as_ref());
        if self.max_size > 0 {
            if st.recent.len() == self.max_size {
                st.recent.pop_front();
            }
            st.recent.push_back(entry);
        }
    }

    /// Remove an in-flight request row without appending to `recent`.
    pub fn end(&self, rid: impl AsRef<str>) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.inflight.remove(rid.as_ref());
    }

    /// Read up to the last `FEED_SEED_BYTES` (1 MiB) of `path`, dropping any truncated first line.
    pub fn tail_lines(path: impl AsRef<Path>) -> Vec<Vec<u8>> {
        let Ok(mut file) = File::open(path.as_ref()) else {
            return Vec::new();
        };
        let Ok(size) = file.seek(SeekFrom::End(0)) else {
            return Vec::new();
        };
        let offset = size.saturating_sub(FEED_SEED_BYTES as u64);
        if file.seek(SeekFrom::Start(offset)).is_err() {
            return Vec::new();
        }
        let mut buf = Vec::new();
        if file
            .take((FEED_SEED_BYTES as u64).saturating_add(1))
            .read_to_end(&mut buf)
            .is_err()
        {
            return Vec::new();
        }
        let mut lines: Vec<Vec<u8>> = buf
            .split(|&b| b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| line.strip_suffix(b"\r").unwrap_or(line).to_vec())
            .collect();
        if size > FEED_SEED_BYTES as u64 && !lines.is_empty() {
            lines.remove(0);
        }
        lines
    }

    /// Seed `recent` from `<path>.1` and `<path>`, ignoring invalid, too-deep, or non-object JSON lines.
    pub fn seed(&self, path: impl AsRef<Path>) {
        if self.max_size == 0 {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.seeded = 0;
            return;
        }
        let path = path.as_ref();
        let mut rotated = OsString::from(path.as_os_str());
        rotated.push(".1");
        let mut lines = Self::tail_lines(Path::new(&rotated));
        lines.extend(Self::tail_lines(path));

        let start = lines.len().saturating_sub(self.max_size);
        let mut rows = Vec::new();
        for line in &lines[start..] {
            if let Ok(val @ Value::Object(_)) = serde_json::from_slice::<Value>(line) {
                rows.push(val);
            }
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let count = rows.len();
        for row in rows {
            if st.recent.len() == self.max_size {
                st.recent.pop_front();
            }
            st.recent.push_back(row);
        }
        st.seeded = count;
    }

    /// Snapshot inflight rows (sorted by `ts_start` with `age_s`), newest-first `recent` capped at `limit`, and `seeded`.
    pub fn snapshot(&self, limit: usize) -> FeedSnapshot {
        let now = (self.clock)();
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut live: Vec<(f64, Value)> = st
            .inflight
            .values()
            .map(|row| {
                let ts_start = row.get("ts_start").and_then(|v| v.as_f64()).unwrap_or(0.0);
                let age_s = ((now - ts_start) * 10.0).round() / 10.0;
                let mut cloned = row.clone();
                if let Value::Object(ref mut map) = cloned {
                    map.insert("age_s".to_string(), json!(age_s));
                }
                (ts_start, cloned)
            })
            .collect();
        live.sort_by(|a, b| a.0.total_cmp(&b.0));
        let inflight = live.into_iter().map(|(_, v)| v).collect();
        let recent = st.recent.iter().rev().take(limit).cloned().collect();
        FeedSnapshot {
            inflight,
            recent,
            seeded: st.seeded,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::thread;

    use tempfile::TempDir;

    use super::*;
    use crate::feed::tail::{parse_request, prompt_tail, UsageTail, PROMPT_TAIL_CHARS};

    fn test_clock(val: f64) -> (Arc<AtomicU64>, Arc<dyn Fn() -> f64 + Send + Sync>) {
        let bits = Arc::new(AtomicU64::new(val.to_bits()));
        let bits_clone = Arc::clone(&bits);
        let clock = Arc::new(move || f64::from_bits(bits_clone.load(Ordering::Relaxed)));
        (bits, clock)
    }

    #[test]
    fn constants_match_v1() {
        assert_eq!(FEED_MAX, 1000);
        assert_eq!(FEED_DEFAULT_LIMIT, 200);
        assert_eq!(FEED_SEED_BYTES, 1 << 20);
    }

    #[test]
    fn case_01_post_row_with_usage_and_request_id() {
        let now = 1000.0;
        let (_, clock) = test_clock(now);
        let feed = RequestFeed::with_clock(FEED_MAX, clock);
        let body = json!({"messages": [{"role": "user", "content": "feed-one"}]}).to_string();
        let (key, messages, req) = parse_request(body.as_bytes());
        let key = key.unwrap();
        assert_eq!(messages.unwrap().len(), 1);
        let req = req.unwrap();

        let rid = "0123456789abcdef";
        feed.begin(
            rid,
            json!({
                "id": rid,
                "ts_start": now,
                "method": "POST",
                "path": "/v1/chat/completions",
                "group": null,
                "key": &key[..16],
                "client": "127.0.0.1",
                "ua": "omp/1.2 test"
            }),
        );
        feed.update(
            rid,
            json!({"group": "A", "prompt_tail": prompt_tail(&req, PROMPT_TAIL_CHARS)}),
        );

        let mut tail = UsageTail::new(false);
        tail.feed(
            json!({
                "group": "A",
                "usage": {"prompt_tokens": 23, "completion_tokens": 9, "prompt_tokens_details": {"cached_tokens": 11}}
            })
            .to_string()
            .as_bytes(),
        );
        let usage = tail.usage().unwrap();
        feed.finish(
            rid,
            json!({
                "id": rid,
                "ts_start": now,
                "ts_end": now + 0.1,
                "method": "POST",
                "path": "/v1/chat/completions",
                "group": "A",
                "status": 200,
                "key": &key[..16],
                "client": "127.0.0.1",
                "ua": "omp/1.2 test",
                "prompt_tokens": usage["prompt_tokens"],
                "cached_tokens": usage["prompt_tokens_details"]["cached_tokens"],
                "completion_tokens": usage["completion_tokens"],
                "prompt_tail": prompt_tail(&req, PROMPT_TAIL_CHARS),
            }),
        );

        let snap = feed.snapshot(FEED_DEFAULT_LIMIT);
        assert!(snap.inflight.is_empty());
        assert_eq!(snap.recent.len(), 1);
        let row = &snap.recent[0];
        assert_eq!(row["group"], "A");
        assert_eq!(row["status"], 200);
        assert_eq!(row["method"], "POST");
        assert_eq!(row["prompt_tokens"], 23);
        assert_eq!(row["cached_tokens"], 11);
        assert_eq!(row["completion_tokens"], 9);
        assert!(row["ua"].as_str().unwrap().starts_with("omp/1.2"));
        assert_eq!(row["client"], "127.0.0.1");
        assert_eq!(row["id"].as_str().unwrap().len(), 16);
        assert!(!row.to_string().contains("content"));
    }

    #[test]
    fn case_02_get_row_in_feed() {
        let (_, clock) = test_clock(100.0);
        let feed = RequestFeed::with_clock(FEED_MAX, clock);
        let rid = "get0000000000001";
        feed.begin(
            rid,
            json!({"id": rid, "ts_start": 100.0, "method": "GET", "path": "/v1/models", "group": "B"}),
        );
        feed.finish(
            rid,
            json!({"id": rid, "ts_start": 100.0, "ts_end": 100.02, "method": "GET", "path": "/v1/models", "group": "B", "status": 200}),
        );
        let snap = feed.snapshot(10);
        assert_eq!(snap.recent[0]["method"], "GET");
        assert_eq!(snap.recent[0]["status"], 200);
        assert_eq!(snap.recent[0]["path"], "/v1/models");
    }

    #[test]
    fn case_03_inflight_sorted_and_end_removes() {
        let (now_bits, clock) = test_clock(100.0);
        let feed = RequestFeed::with_clock(FEED_MAX, clock);
        feed.begin(
            "r2",
            json!({"id": "r2", "ts_start": 98.0, "method": "POST", "path": "/v1/chat/completions", "group": "B"}),
        );
        feed.begin(
            "r1",
            json!({"id": "r1", "ts_start": 95.0, "method": "POST", "path": "/v1/chat/completions", "group": null}),
        );
        feed.update("r1", json!({"group": "A"}));

        let live = feed.snapshot(10).inflight;
        assert_eq!(
            live.iter().map(|r| r["id"].as_str().unwrap()).collect::<Vec<_>>(),
            vec!["r1", "r2"]
        );
        assert_eq!(live[0]["group"], "A");
        assert_eq!(live[0]["age_s"], 5.0);
        assert_eq!(live[1]["age_s"], 2.0);

        now_bits.store(101.0f64.to_bits(), Ordering::Relaxed);
        feed.finish(
            "r1",
            json!({"id": "r1", "ts_start": 95.0, "ts_end": 101.0, "status": 200, "group": "A"}),
        );
        let snap = feed.snapshot(10);
        assert_eq!(
            snap.inflight.iter().map(|r| r["id"].as_str().unwrap()).collect::<Vec<_>>(),
            vec!["r2"]
        );
        assert_eq!(
            snap.recent.iter().map(|r| r["id"].as_str().unwrap()).collect::<Vec<_>>(),
            vec!["r1"]
        );

        feed.end("r2");
        assert!(feed.snapshot(10).inflight.is_empty());
        assert_eq!(feed.snapshot(10).recent.len(), 1);
    }

    #[test]
    fn case_05_and_06_snapshot_structure_and_limit() {
        let (_, clock) = test_clock(50.0);
        let feed = RequestFeed::with_clock(10, clock);
        let empty = feed.snapshot(10);
        assert!(empty.inflight.is_empty());
        assert!(empty.recent.is_empty());
        assert_eq!(empty.seeded, 0);

        for i in 0..5 {
            feed.finish(format!("r{i}"), json!({"id": format!("r{i}"), "ts_start": i as f64}));
        }
        assert_eq!(
            feed.snapshot(1).recent.iter().map(|r| r["id"].as_str().unwrap()).collect::<Vec<_>>(),
            vec!["r4"]
        );
        assert_eq!(
            feed.snapshot(3).recent.iter().map(|r| r["id"].as_str().unwrap()).collect::<Vec<_>>(),
            vec!["r4", "r3", "r2"]
        );
        assert!(feed.snapshot(0).recent.is_empty());
    }

    #[test]
    fn case_07_seed_from_rotated_and_current_and_large_file() {
        let dir = TempDir::new().unwrap();
        let seeded = dir.path().join("seed.jsonl");
        let rotated = dir.path().join("seed.jsonl.1");

        fs::write(
            &rotated,
            format!(
                "{}\n",
                json!({"ts_start": 99.0, "status": 200, "path": "/v1/chat/completions", "group": "A", "key": "rotated"})
            ),
        )
        .unwrap();

        let mut content = format!("{}{}\n", "[".repeat(5000), "]".repeat(5000));
        for i in 0..3 {
            content.push_str(&format!(
                "{}\n",
                json!({
                    "ts_start": 100.0 + i as f64,
                    "ts_end": 101.0 + i as f64,
                    "status": 200,
                    "path": "/v1/chat/completions",
                    "group": "A",
                    "key": format!("k{i}")
                })
            ));
        }
        content.push_str("{not json\n");
        content.push_str("[1, 2, 3]\n");
        fs::write(&seeded, content).unwrap();

        let feed = RequestFeed::default();
        feed.seed(&seeded);
        let snap = feed.snapshot(20);
        assert_eq!(snap.seeded, 4);
        assert_eq!(
            snap.recent.iter().map(|r| r["key"].as_str().unwrap()).collect::<Vec<_>>(),
            vec!["k2", "k1", "k0", "rotated"]
        );

        // Large file > FEED_SEED_BYTES drops partial first line
        let big = dir.path().join("big.jsonl");
        let filler = format!("{}\n", json!({"key": "old", "pad": "x".repeat(1000)}));
        let repeats = (FEED_SEED_BYTES / filler.len()) + 50;
        let mut f = File::create(&big).unwrap();
        for _ in 0..repeats {
            f.write_all(filler.as_bytes()).unwrap();
        }
        writeln!(f, "{}", json!({"key": "newest"})).unwrap();
        drop(f);

        let small_feed = RequestFeed::new(5);
        small_feed.seed(&big);
        let recent = small_feed.snapshot(5).recent;
        assert_eq!(recent.len(), 5);
        assert_eq!(recent[0]["key"], "newest");
    }

    #[test]
    fn case_08_unknown_pinned_group_400_row() {
        let (_, clock) = test_clock(100.0);
        let feed = RequestFeed::with_clock(FEED_MAX, clock);
        let rid = "pin0000000000001";
        feed.begin(
            rid,
            json!({"id": rid, "ts_start": 99.9, "method": "POST", "path": "/v1/chat/completions", "group": null}),
        );
        feed.finish(
            rid,
            json!({
                "id": rid,
                "ts_start": 99.9,
                "ts_end": 100.0,
                "status": 400,
                "error": true,
                "reason": "unknown pinned group"
            }),
        );
        let snap = feed.snapshot(10);
        assert!(snap.inflight.is_empty());
        assert_eq!(snap.recent[0]["status"], 400);
        assert_eq!(snap.recent[0]["error"], true);
        assert_eq!(snap.recent[0]["reason"], "unknown pinned group");
    }

    #[test]
    fn request_log_0600_concurrent_errors_and_rotation() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("sub").join("requests.jsonl");
        let rlog = RequestLog::new(&log_path, 1.0);
        rlog.write(&json!({"group": "S1", "prompt_tokens": 23}));
        assert_eq!(
            rlog.stats(),
            json!({"path": log_path.to_string_lossy(), "lines": 1, "errors": 0})
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&log_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Concurrent writes
        let conc_path = dir.path().join("concurrent.jsonl");
        let conc_log = Arc::new(RequestLog::new(&conc_path, 10.0));
        let mut handles = Vec::new();
        for idx in 0..8 {
            let log_ref = Arc::clone(&conc_log);
            handles.push(thread::spawn(move || {
                for j in 0..10 {
                    log_ref.write(&json!({"idx": idx, "j": j, "pad": "x".repeat(100)}));
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(conc_log.stats()["lines"], 80);
        assert_eq!(conc_log.stats()["errors"], 0);
        let content = fs::read_to_string(&conc_path).unwrap();
        let parsed: Vec<Value> = content
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .collect();
        assert_eq!(parsed.len(), 80);

        // Write error counted
        let blocker = dir.path().join("is-a-file");
        fs::write(&blocker, "block").unwrap();
        let bad_path = blocker.join("requests.jsonl");
        let bad_log = RequestLog::new(&bad_path, 1.0);
        bad_log.write(&json!({"status": 200}));
        assert_eq!(
            bad_log.stats(),
            json!({"path": bad_path.to_string_lossy(), "lines": 0, "errors": 1})
        );

        // Rotation at size cap
        let rot_path = dir.path().join("rotate.jsonl");
        let rot_log = RequestLog::new(&rot_path, 0.001);
        for i in 0..25 {
            rot_log.write(&json!({"i": i, "payload": "x".repeat(100)}));
        }
        let rot_1 = dir.path().join("rotate.jsonl.1");
        assert!(rot_1.exists());
        assert!(rot_path.exists());
        assert!(fs::metadata(&rot_path).unwrap().len() > 0);
        assert_eq!(rot_log.stats()["lines"], 25);
        assert_eq!(rot_log.stats()["errors"], 0);
    }
}
