//! Mtime-cached /v1/internal/* HTTP client and mode report helpers (owned by V2-U7).

use std::fmt;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use http::{HeaderValue, Method, Request};
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::net::TcpStream;

use crate::types::{BackendSpec, InternalApi, ModeReport};

#[derive(Default)]
struct KeyCache {
    mtime: Option<SystemTime>,
    key: Option<String>,
}

/// Internal `/v1/internal/*` HTTP/1.1 client with mtime-cached secret file reading.
///
/// Never logs or formats the secret in `Debug` output.
pub struct InternalClient {
    key_file: Option<PathBuf>,
    cache: Mutex<KeyCache>,
}

impl fmt::Debug for InternalClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InternalClient")
            .field("key_file", &self.key_file)
            .field("key", &"<redacted>")
            .finish()
    }
}

impl InternalClient {
    /// Create a new `InternalClient` reading the bearer secret from `key_file`.
    pub fn new(key_file: Option<PathBuf>) -> Self {
        Self {
            key_file,
            cache: Mutex::new(KeyCache::default()),
        }
    }

    /// Create a new `InternalClient` from an explicit key file path.
    pub fn from_path(path: impl Into<PathBuf>) -> Self {
        Self::new(Some(path.into()))
    }

    /// Convenience helper for `GET` requests.
    pub async fn get_json(
        &self,
        backend: &BackendSpec,
        path: &str,
        timeout: Duration,
    ) -> (u16, Option<Value>, Option<String>) {
        self.call(backend, "GET", path, None, timeout).await
    }

    /// Convenience helper for `POST` requests.
    pub async fn post_json(
        &self,
        backend: &BackendSpec,
        path: &str,
        payload: Option<&Value>,
        timeout: Duration,
    ) -> (u16, Option<Value>, Option<String>) {
        self.call(backend, "POST", path, payload, timeout).await
    }

    #[cfg(test)]
    pub(crate) async fn call_on_io<IO>(
        &self,
        io: IO,
        host_hdr: &str,
        method: &str,
        path: &str,
        payload: Option<&Value>,
        timeout: Duration,
    ) -> (u16, Option<Value>, Option<String>)
    where
        IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let Some(secret) = self.current_key() else {
            return (401, None, None);
        };
        http_json_on_io(io, host_hdr, method, path, Some(&secret), payload, timeout).await
    }

    fn read_cached_key(path: &Path, cache: &mut KeyCache) -> Option<String> {
        let mtime = match std::fs::metadata(path).and_then(|m| m.modified()) {
            Ok(m) => m,
            Err(_) => {
                cache.mtime = None;
                cache.key = None;
                return None;
            }
        };
        if cache.mtime == Some(mtime) {
            return cache.key.clone();
        }
        match std::fs::read_to_string(path) {
            Ok(raw) => {
                let trimmed = raw.trim();
                let key = if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed.to_string())
                };
                cache.mtime = Some(mtime);
                cache.key = key.clone();
                key
            }
            Err(_) => {
                cache.mtime = None;
                cache.key = None;
                None
            }
        }
    }
}

#[async_trait]
impl InternalApi for InternalClient {
    fn current_key(&self) -> Option<String> {
        let path = self.key_file.as_deref()?;
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        Self::read_cached_key(path, &mut cache)
    }

    async fn call(
        &self,
        backend: &BackendSpec,
        method: &str,
        path: &str,
        payload: Option<&Value>,
        timeout: Duration,
    ) -> (u16, Option<Value>, Option<String>) {
        if backend.scheme != "http" {
            return (0, None, Some(format!("unsupported scheme: {}", backend.scheme)));
        }
        let Some(secret) = self.current_key() else {
            return (401, None, None);
        };
        http_json_request(
            &backend.addr(),
            &backend.addr(),
            method,
            path,
            Some(&secret),
            payload,
            timeout,
        )
        .await
    }
}

/// Shared HTTP/1.1 JSON request helper used by `InternalClient` and `ProgressWatchdog`.
pub(crate) async fn http_json_request(
    addr: &str,
    host_hdr: &str,
    method: &str,
    path: &str,
    bearer_secret: Option<&str>,
    payload: Option<&Value>,
    timeout: Duration,
) -> (u16, Option<Value>, Option<String>) {
    let op = async {
        let stream = match TcpStream::connect(addr).await {
            Ok(s) => s,
            Err(e) => {
                let reason = if e.kind() == ErrorKind::TimedOut {
                    "timeout".to_string()
                } else {
                    format!("connect: {e}")
                };
                return (0, None, Some(reason));
            }
        };
        http_json_on_io_inner(
            stream,
            host_hdr,
            method,
            path,
            bearer_secret,
            payload,
        )
        .await
    };

    match tokio::time::timeout(timeout, op).await {
        Ok(res) => res,
        Err(_) => (0, None, Some("timeout".to_string())),
    }
}

#[cfg(test)]
pub(crate) async fn http_json_on_io<IO>(
    io: IO,
    host_hdr: &str,
    method: &str,
    path: &str,
    bearer_secret: Option<&str>,
    payload: Option<&Value>,
    timeout: Duration,
) -> (u16, Option<Value>, Option<String>)
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    match tokio::time::timeout(
        timeout,
        http_json_on_io_inner(io, host_hdr, method, path, bearer_secret, payload),
    )
    .await
    {
        Ok(res) => res,
        Err(_) => (0, None, Some("timeout".to_string())),
    }
}

async fn http_json_on_io_inner<IO>(
    stream: IO,
    host_hdr: &str,
    method: &str,
    path: &str,
    bearer_secret: Option<&str>,
    payload: Option<&Value>,
) -> (u16, Option<Value>, Option<String>)
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let Ok(parsed_method) = Method::from_bytes(method.as_bytes()) else {
        return (0, None, Some("http".to_string()));
    };

    let body_bytes: Vec<u8> = match payload {
        Some(v) => match serde_json::to_vec(v) {
            Ok(b) => b,
            Err(_) => return (0, None, Some("http".to_string())),
        },
        None => Vec::new(),
    };

    let io = TokioIo::new(stream);
    let (mut sender, conn) = match http1::handshake(io).await {
        Ok(parts) => parts,
        Err(_) => return (0, None, Some("http".to_string())),
    };
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = Request::builder()
        .method(parsed_method)
        .uri(path)
        .header(http::header::HOST, host_hdr)
        .header(http::header::CONNECTION, "close");

    if let Some(secret) = bearer_secret {
        let auth_val = format!("Bearer {secret}");
        let Ok(hv) = HeaderValue::from_str(&auth_val) else {
            return (401, None, None);
        };
        builder = builder.header(http::header::AUTHORIZATION, hv);
    }

    if payload.is_some() {
        builder = builder
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::CONTENT_LENGTH, body_bytes.len());
    }

    let req = match builder.body(Full::new(Bytes::from(body_bytes))) {
        Ok(r) => r,
        Err(_) => return (0, None, Some("http".to_string())),
    };

    let resp = match sender.send_request(req).await {
        Ok(r) => r,
        Err(_) => return (0, None, Some("http".to_string())),
    };

    let status = resp.status().as_u16();
    let collected = match Limited::new(resp.into_body(), 4 * 1024 * 1024)
        .collect()
        .await
    {
        Ok(c) => c.to_bytes(),
        Err(_) => return (0, None, Some("http".to_string())),
    };

    let parsed = serde_json::from_slice::<Value>(&collected).ok();
    (status, parsed, None)
}

/// Return `true` when `/v1/internal/drain` JSON confirms clean drain (`{"drained": true}`).
pub fn drained_clean(v: &Value) -> bool {
    v.get("drained").and_then(|d| d.as_bool()) == Some(true)
}

/// Validate and normalize a `/v1/internal/mode` JSON payload matching `ds41-router.py:2808-2822`.
pub fn valid_mode_report(v: &Value) -> Option<ModeReport> {
    let obj = v.as_object()?;

    let mode = obj.get("mode")?.as_str()?;
    if !matches!(mode, "tp1" | "tp2" | "tp4") {
        return None;
    }

    let state = obj.get("state")?.as_str()?;
    if !matches!(
        state,
        "idle"
            | "draining"
            | "forming"
            | "formed"
            | "releasing"
            | "released"
            | "aborting"
            | "aborted"
    ) {
        return None;
    }

    let role = obj.get("role")?.as_str()?;
    if !matches!(role, "none" | "leader" | "follower") {
        return None;
    }

    let n = obj.get("n")?.as_u64()?;
    let high_water = obj.get("high_water")?.as_u64()?;
    let peers = obj.get("peers")?.as_u64()?;
    let in_flight = obj.get("in_flight")?.as_u64()?;
    let stalled_ms = obj.get("stalled_ms")?.as_u64()?;

    if high_water < n {
        return None;
    }

    let quarantined = obj.get("quarantined")?.as_bool()?;
    let admitting = obj.get("admitting")?.as_bool()?;
    let failure = obj.get("failure")?.as_str()?;

    let failure_rank_val = obj.get("failure_rank")?;
    let failure_rank = if failure_rank_val.is_null() {
        None
    } else {
        Some(failure_rank_val.as_i64()?)
    };

    let progress_val = obj.get("progress")?;
    let progress = if progress_val.is_null() {
        None
    } else {
        Some(progress_val.as_u64()?)
    };

    let clock_ms = obj.get("clock_ms").and_then(|c| c.as_i64());
    let room_mib = obj.get("room_mib").and_then(|r| r.as_u64());
    let build_id = obj
        .get("build_id")
        .and_then(|b| b.as_str())
        .map(str::to_string);
    let cache_rdma = obj
        .get("cache_rdma")
        .and_then(|c| c.as_bool())
        .unwrap_or(false);

    let group = match obj.get("group") {
        None | Some(Value::Null) => None,
        Some(g) => Some(g.as_str()?.to_string()),
    };
    let size = match obj.get("size") {
        None | Some(Value::Null) => None,
        Some(s) => Some(u32::try_from(s.as_u64()?).ok().filter(|v| matches!(v, 1 | 2 | 4))?),
    };

    Some(ModeReport {
        mode: mode.to_string(),
        n,
        high_water,
        state: state.to_string(),
        role: role.to_string(),
        peers,
        progress,
        quarantined,
        admitting,
        in_flight,
        stalled_ms,
        failure: failure.to_string(),
        failure_rank,
        clock_ms,
        room_mib,
        build_id,
        cache_rdma,
        group,
        size,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::TempDir;

    fn sample_backend(port: u16) -> BackendSpec {
        BackendSpec {
            name: "S1".to_string(),
            url: format!("http://127.0.0.1:{port}"),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port,
            box_name: "studio1".to_string(),
            mem_total_gb: Some(512.0),
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        }
    }

    fn base_report() -> Value {
        json!({
            "mode": "tp1",
            "n": 0,
            "high_water": 0,
            "state": "idle",
            "role": "none",
            "peers": 0,
            "progress": null,
            "quarantined": false,
            "admitting": true,
            "in_flight": 0,
            "stalled_ms": 0,
            "failure": "none",
            "failure_rank": null,
            "clock_ms": 1700000000000i64,
            "room_mib": 32768,
            "build_id": "abc123",
            "cache_rdma": true
        })
    }

    #[test]
    fn valid_mode_report_accepts_valid_and_rejects_invalid() {
        let ok = base_report();
        let parsed = valid_mode_report(&ok).expect("valid report");
        assert_eq!(parsed.mode, "tp1");
        assert_eq!(parsed.room_mib, Some(32768));
        assert!(parsed.cache_rdma);

        // hw < n rejected
        let mut bad_hw = base_report();
        bad_hw["n"] = json!(5);
        bad_hw["high_water"] = json!(4);
        assert!(valid_mode_report(&bad_hw).is_none());

        // bad mode/state/role
        for (k, v) in [
            ("mode", json!("tp3")),
            ("group", json!(12)),
            ("size", json!(3)),
            ("size", json!("2")),
            ("state", json!("unknown")),
            ("role", json!("master")),
            ("n", json!(-1)),
            ("n", json!(true)),
            ("n", json!(1.5)),
            ("quarantined", json!(0)),
            ("admitting", json!("true")),
            ("failure", json!(null)),
            ("failure_rank", json!("0")),
            ("progress", json!("10")),
        ] {
            let mut r = base_report();
            r[k] = v;
            assert!(valid_mode_report(&r).is_none(), "expected none for {k}");
        }

        // missing failure_rank or progress key rejected
        let mut no_rank = base_report();
        no_rank.as_object_mut().unwrap().remove("failure_rank");
        assert!(valid_mode_report(&no_rank).is_none());

        let mut no_prog = base_report();
        no_prog.as_object_mut().unwrap().remove("progress");
        assert!(valid_mode_report(&no_prog).is_none());

        // 2-state servers omit group/size; 3-state servers report them per box
        assert_eq!((parsed.group.clone(), parsed.size), (None, None));
        let mut pair = base_report();
        pair["mode"] = json!("tp2");
        pair["group"] = json!("P34");
        pair["size"] = json!(2);
        let p = valid_mode_report(&pair).unwrap();
        assert_eq!((p.mode.as_str(), p.group.as_deref(), p.size), ("tp2", Some("P34"), Some(2)));
        let mut solo = base_report();
        solo["group"] = json!(null);
        solo["size"] = json!(1);
        let p = valid_mode_report(&solo).unwrap();
        assert_eq!((p.group, p.size), (None, Some(1)));

        // non-null integer progress & failure_rank accepted
        let mut with_vals = base_report();
        with_vals["progress"] = json!(42);
        with_vals["failure_rank"] = json!(2);
        let p = valid_mode_report(&with_vals).unwrap();
        assert_eq!(p.progress, Some(42));
        assert_eq!(p.failure_rank, Some(2));
    }

    #[test]
    fn drained_clean_matches_exact_boolean() {
        assert!(drained_clean(&json!({"drained": true})));
        assert!(!drained_clean(&json!({"drained": false})));
        assert!(!drained_clean(&json!({"drained": 1})));
        assert!(!drained_clean(&json!({})));
    }

    #[tokio::test]
    async fn internal_client_401_on_missing_or_empty_key_and_never_logs_secret() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("missing-key");
        let client = InternalClient::new(Some(missing.clone()));
        let b = sample_backend(9);

        assert_eq!(client.current_key(), None);
        let (status, body, err) = client
            .call(&b, "GET", "/v1/internal/mode", None, Duration::from_millis(200))
            .await;
        assert_eq!((status, body, err), (401, None, None));

        // Empty key file also yields 401
        std::fs::write(&missing, "   \n").unwrap();
        let (status, _, _) = client
            .call(&b, "GET", "/v1/internal/mode", None, Duration::from_millis(200))
            .await;
        assert_eq!(status, 401);

        // Debug must never reveal secret
        std::fs::write(&missing, "super-secret-token\n").unwrap();
        assert_eq!(client.current_key().as_deref(), Some("super-secret-token"));
        let dbg = format!("{client:?}");
        assert!(!dbg.contains("super-secret-token"));
    }

    #[tokio::test]
    async fn internal_client_mtime_reload_and_auth_header() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = TempDir::new().unwrap();
        let key_path = dir.path().join("internal-key");
        std::fs::write(&key_path, "secret-v1\n").unwrap();

        let client = InternalClient::from_path(&key_path);
        let mut seen_auths = Vec::new();

        // Call 1 with secret-v1 over in-memory duplex HTTP/1.1 stream
        let (client_io1, mut server_io1) = tokio::io::duplex(8192);
        let server1 = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            let n = server_io1.read(&mut buf).await.unwrap();
            let req_str = String::from_utf8_lossy(&buf[..n]);
            let auth = req_str
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                .map(|l| l.split_once(':').unwrap().1.trim().to_string())
                .unwrap_or_default();
            let body = r#"{"ok":true}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            server_io1.write_all(resp.as_bytes()).await.unwrap();
            auth
        });

        let (st, val, err) = client
            .call_on_io(
                client_io1,
                "127.0.0.1:11300",
                "GET",
                "/v1/internal/mode",
                None,
                Duration::from_secs(1),
            )
            .await;
        assert_eq!(st, 200);
        assert_eq!(val.unwrap()["ok"], json!(true));
        assert!(err.is_none());
        seen_auths.push(server1.await.unwrap());

        // Rewrite key with bumped mtime to verify reload.
        std::fs::write(&key_path, "secret-v2\n").unwrap();
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&key_path)
            .unwrap();
        file.set_modified(SystemTime::now() + Duration::from_secs(2))
            .unwrap();

        let (client_io2, mut server_io2) = tokio::io::duplex(8192);
        let server2 = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            let n = server_io2.read(&mut buf).await.unwrap();
            let req_str = String::from_utf8_lossy(&buf[..n]);
            let auth = req_str
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                .map(|l| l.split_once(':').unwrap().1.trim().to_string())
                .unwrap_or_default();
            let body = r#"{"drained":true}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            server_io2.write_all(resp.as_bytes()).await.unwrap();
            auth
        });

        let (st2, val2, _) = client
            .call_on_io(
                client_io2,
                "127.0.0.1:11300",
                "POST",
                "/v1/internal/drain",
                Some(&json!({"n": 1})),
                Duration::from_secs(1),
            )
            .await;
        assert_eq!(st2, 200);
        assert!(drained_clean(&val2.unwrap()));
        seen_auths.push(server2.await.unwrap());

        assert_eq!(seen_auths, vec!["Bearer secret-v1", "Bearer secret-v2"]);

        // Removing key file resets cache to 401.
        std::fs::remove_file(&key_path).unwrap();
        let (client_io3, _server_io3) = tokio::io::duplex(1024);
        let (st3, _, _) = client
            .call_on_io(
                client_io3,
                "127.0.0.1:11300",
                "GET",
                "/v1/internal/mode",
                None,
                Duration::from_secs(1),
            )
            .await;
        assert_eq!(st3, 401);
    }

    #[tokio::test]
    async fn internal_client_timeout_and_connect_errors() {
        let dir = TempDir::new().unwrap();
        let key_path = dir.path().join("internal-key");
        std::fs::write(&key_path, "k\n").unwrap();

        let client = InternalClient::from_path(&key_path);

        // Stalled server stream triggers per-call timeout
        let (client_io, _server_io) = tokio::io::duplex(1024);
        let (st, val, err) = client
            .call_on_io(
                client_io,
                "127.0.0.1:11300",
                "GET",
                "/v1/internal/mode",
                None,
                Duration::from_millis(50),
            )
            .await;
        assert_eq!(st, 0);
        assert!(val.is_none());
        assert_eq!(err.as_deref(), Some("timeout"));

        // Unreachable TCP port returns connect error
        let b = sample_backend(9);
        let (st2, val2, err2) = client
            .call(&b, "GET", "/v1/internal/mode", None, Duration::from_millis(200))
            .await;
        assert_eq!(st2, 0);
        assert!(val2.is_none());
        assert!(err2.as_deref().is_some_and(|e| e.starts_with("connect: ") && e.contains("refused")), "{err2:?}");

        // Non-http backend is refused before opening TCP or sending internal_key
        let mut https_b = sample_backend(9);
        https_b.scheme = "https".to_string();
        let (st3, val3, err3) = client
            .call(
                &https_b,
                "GET",
                "/v1/internal/mode",
                None,
                Duration::from_millis(200),
            )
            .await;
        assert_eq!(st3, 0);
        assert!(val3.is_none());
        assert_eq!(err3.as_deref(), Some("unsupported scheme: https"));
    }
}
