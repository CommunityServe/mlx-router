//! Direct-to-server `recent_requests` inspection and bounded parallel TTL cache.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use crate::util::join_all;
use http::header::{AUTHORIZATION, CONNECTION, HOST};
use http_body_util::{BodyExt, Empty, Limited};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::types::{unix_now_s, BackendSpec, DirectReport};

/// Default per-backend HTTP timeout for `/metrics.json` direct-row polls.
pub const DIRECT_TIMEOUT_S: f64 = 1.0;
/// Default overall parallel deadline for `DirectCache::snapshot`.
pub const DIRECT_DEADLINE_S: f64 = 2.0;

pub type FetchFuture = Pin<Box<dyn Future<Output = (u16, Bytes)> + Send>>;
pub type FetchFn = Arc<dyn Fn(BackendSpec, Option<String>, Duration) -> FetchFuture + Send + Sync>;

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

async fn http_fetch_over_io<IO>(
    stream: IO,
    host_header: &str,
    api_key: Option<String>,
) -> Option<(u16, Bytes)>
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await.ok()?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = hyper::Request::builder()
        .method("GET")
        .uri("/metrics.json")
        .header(HOST, host_header)
        .header(CONNECTION, "close");
    if let Some(key) = api_key.as_deref().filter(|k| !k.is_empty()) {
        builder = builder.header(AUTHORIZATION, format!("Bearer {key}"));
    }
    let req = builder.body(Empty::<Bytes>::new()).ok()?;
    let resp = sender.send_request(req).await.ok()?;
    let status = resp.status().as_u16();
    let body = Limited::new(resp.into_body(), 16 * 1024 * 1024)
        .collect()
        .await
        .ok()?
        .to_bytes();
    Some((status, body))
}

async fn http_fetch_metrics(
    backend: BackendSpec,
    api_key: Option<String>,
    timeout: Duration,
) -> (u16, Bytes) {
    if backend.scheme != "http" {
        return (502, Bytes::new());
    }
    let addr = backend.addr();
    let fut = async move {
        let stream = TcpStream::connect(&addr).await.ok()?;
        http_fetch_over_io(stream, &addr, api_key).await
    };

    match tokio::time::timeout(timeout, fut).await {
        Ok(Some(res)) => res,
        _ => (502, Bytes::new()),
    }
}

fn build_direct_report(backend: &BackendSpec, status: u16, data: &[u8]) -> DirectReport {
    let mut report = DirectReport {
        at: backend.addr(),
        available: false,
        note: String::new(),
        rows: Vec::new(),
        via_router: 0,
        total: 0,
    };
    if status != 200 {
        report.note = if status == 502 {
            "server unreachable".to_string()
        } else {
            format!("/metrics.json answered {status}")
        };
        return report;
    }
    let ring = serde_json::from_slice::<Value>(data)
        .ok()
        .and_then(|v| v.as_object().and_then(|m| m.get("recent_requests")).cloned());
    let Some(Value::Array(items)) = ring else {
        report.note = "server has no recent_requests (needs the request-ring build)".to_string();
        return report;
    };
    let rows: Vec<Value> = items.into_iter().filter(|r| r.is_object()).collect();
    let total = rows.len();
    let mut direct: Vec<Value> = rows
        .into_iter()
        .filter(|r| !r.get("router_id").is_some_and(is_truthy))
        .collect();
    let via_router = total - direct.len();
    direct.reverse();
    report.available = true;
    report.rows = direct;
    report.via_router = via_router;
    report.total = total;
    report
}

/// Fetch a backend's `/metrics.json` and split `recent_requests` by absent `router_id` (newest first).
pub async fn direct_rows(
    backend: &BackendSpec,
    api_key: Option<&str>,
    timeout: Duration,
) -> DirectReport {
    let (status, data) =
        http_fetch_metrics(backend.clone(), api_key.map(str::to_string), timeout).await;
    build_direct_report(backend, status, &data)
}

struct DirectCacheState {
    cache: Option<(f64, BTreeMap<String, DirectReport>)>,
    fetches: HashMap<String, watch::Receiver<Option<DirectReport>>>,
}

/// Parallel, deadline-bounded TTL cache for direct-to-server request rows.
pub struct DirectCache {
    backends: Vec<BackendSpec>,
    api_key: Option<String>,
    ttl_s: f64,
    timeout: Duration,
    deadline: Duration,
    fetcher: FetchFn,
    clock: Arc<dyn Fn() -> f64 + Send + Sync>,
    state: Mutex<DirectCacheState>,
}

impl std::fmt::Debug for DirectCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DirectCache")
            .field("backends", &self.backends.len())
            .field("ttl_s", &self.ttl_s)
            .field("timeout", &self.timeout)
            .field("deadline", &self.deadline)
            .finish()
    }
}

impl DirectCache {
    /// Create a `DirectCache` with default TTL (2.0 s), timeout (`DIRECT_TIMEOUT_S`), and deadline (`DIRECT_DEADLINE_S`).
    pub fn new(backends: Vec<BackendSpec>, api_key: Option<String>) -> Self {
        Self::with_options(
            backends,
            api_key,
            2.0,
            Duration::from_secs_f64(DIRECT_TIMEOUT_S),
            Duration::from_secs_f64(DIRECT_DEADLINE_S),
        )
    }

    /// Create a `DirectCache` with explicit `ttl_s`, `timeout`, and `deadline`.
    pub fn with_options(
        backends: Vec<BackendSpec>,
        api_key: Option<String>,
        ttl_s: f64,
        timeout: Duration,
        deadline: Duration,
    ) -> Self {
        let default_fetcher: FetchFn = Arc::new(|backend, key, t| {
            Box::pin(async move { http_fetch_metrics(backend, key, t).await })
        });
        Self::with_hooks(
            backends,
            api_key,
            ttl_s,
            timeout,
            deadline,
            default_fetcher,
            Arc::new(unix_now_s),
        )
    }

    /// Create a `DirectCache` with custom fetcher and clock hooks (for deterministic testing).
    pub fn with_hooks(
        backends: Vec<BackendSpec>,
        api_key: Option<String>,
        ttl_s: f64,
        timeout: Duration,
        deadline: Duration,
        fetcher: FetchFn,
        clock: Arc<dyn Fn() -> f64 + Send + Sync>,
    ) -> Self {
        Self {
            backends,
            api_key,
            ttl_s,
            timeout,
            deadline,
            fetcher,
            clock,
            state: Mutex::new(DirectCacheState {
                cache: None,
                fetches: HashMap::new(),
            }),
        }
    }

    /// Return per-backend direct request reports, polling expired caches in parallel without
    /// holding any mutex across `.await`.
    pub async fn snapshot(&self) -> BTreeMap<String, DirectReport> {
        let pending: Vec<(BackendSpec, watch::Receiver<Option<DirectReport>>)> = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let now = (self.clock)();
            if let Some((expires_at, ref cached)) = st.cache {
                if now < expires_at {
                    return cached.clone();
                }
            }
            let mut list = Vec::with_capacity(self.backends.len());
            for backend in &self.backends {
                let reuse = st
                    .fetches
                    .get(&backend.name)
                    .filter(|rx| rx.borrow().is_none() && rx.has_changed().is_ok())
                    .cloned();
                let rx = if let Some(existing) = reuse {
                    existing
                } else {
                    let (tx, rx) = watch::channel(None);
                    st.fetches.insert(backend.name.clone(), rx.clone());
                    let b_clone = backend.clone();
                    let key_clone = self.api_key.clone();
                    let timeout = self.timeout;
                    let fetcher = Arc::clone(&self.fetcher);
                    tokio::spawn(async move {
                        let (status, body) = fetcher(b_clone.clone(), key_clone, timeout).await;
                        let report = build_direct_report(&b_clone, status, &body);
                        let _ = tx.send(Some(report));
                    });
                    rx
                };
                list.push((backend.clone(), rx));
            }
            list
        };

        let deadline_at = crate::util::safe_tokio_deadline(self.deadline);
        let deadline_s = self.deadline.as_secs_f64();
        let waiters = pending.into_iter().map(|(backend, mut rx)| async move {
            let res = tokio::time::timeout_at(deadline_at, rx.wait_for(|v| v.is_some())).await;
            let report = match res {
                Ok(Ok(guard)) => guard.clone().unwrap_or_else(|| DirectReport {
                    at: backend.addr(),
                    available: false,
                    note: "server unreachable".to_string(),
                    rows: Vec::new(),
                    via_router: 0,
                    total: 0,
                }),
                Ok(Err(_)) => DirectReport {
                    at: backend.addr(),
                    available: false,
                    note: "server unreachable".to_string(),
                    rows: Vec::new(),
                    via_router: 0,
                    total: 0,
                },
                Err(_) => DirectReport {
                    at: backend.addr(),
                    available: false,
                    note: format!("/metrics.json did not answer within {deadline_s} s"),
                    rows: Vec::new(),
                    via_router: 0,
                    total: 0,
                },
            };
            (backend.name, report)
        });

        let results = join_all(waiters).await;
        let value: BTreeMap<String, DirectReport> = results.into_iter().collect();

        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let expires_at = (self.clock)() + self.ttl_s;
        st.cache = Some((expires_at, value.clone()));
        value
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Instant;

    use http::Response;
    use hyper::service::service_fn;
    use serde_json::json;
    use tokio::sync::Notify;

    use super::*;

    fn make_backend(name: &str, host: &str, port: u16) -> BackendSpec {
        BackendSpec {
            name: name.to_string(),
            url: format!("http://{host}:{port}"),
            scheme: "http".to_string(),
            host: host.to_string(),
            port,
            box_name: format!("box-{name}"),
            mem_total_gb: None,
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        }
    }

    async fn fetch_via_duplex_server(
        backend: &BackendSpec,
        api_key: Option<&str>,
        status: u16,
        body: String,
        expected_auth: Option<&'static str>,
    ) -> DirectReport {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            let io = TokioIo::new(server_io);
            let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                let body = body.clone();
                async move {
                    if let Some(auth) = expected_auth {
                        let hdr = req
                            .headers()
                            .get(AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if hdr != auth {
                            return Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(403)
                                    .body(http_body_util::Full::new(Bytes::new()))
                                    .unwrap(),
                            );
                        }
                    }
                    Ok::<_, hyper::Error>(
                        Response::builder()
                            .status(status)
                            .header("Content-Type", "application/json")
                            .body(http_body_util::Full::new(Bytes::from(body)))
                            .unwrap(),
                    )
                }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, svc)
                .await;
        });
        let (resp_status, resp_body) =
            http_fetch_over_io(client_io, &backend.addr(), api_key.map(str::to_string))
                .await
                .unwrap();
        build_direct_report(backend, resp_status, &resp_body)
    }

    #[test]
    fn constants_match_v1() {
        assert_eq!(DIRECT_TIMEOUT_S, 1.0);
        assert_eq!(DIRECT_DEADLINE_S, 2.0);
    }

    #[tokio::test]
    async fn case_04_direct_rows_split_and_missing_ring_over_http() {
        let now = 1000.0;
        let payload_a = json!({
            "counters": {},
            "recent_requests": [
                {
                    "id": 7,
                    "ts_start": now - 2.0,
                    "ts_end": now - 1.0,
                    "path": "/v1/chat/completions",
                    "outcome": "success",
                    "prompt_tokens": 100,
                    "cached_tokens": 0,
                    "generation_tokens": 5,
                    "ttft_ms": 120.0,
                    "dur_ms": 900.0,
                    "stream": true,
                    "client": "other",
                    "peer": "10.0.0.9",
                    "router_id": null,
                    "prompt_tail": "<user>direct q"
                },
                {
                    "id": 8,
                    "ts_start": now - 1.0,
                    "ts_end": now,
                    "path": "/v1/chat/completions",
                    "outcome": "success",
                    "prompt_tokens": 23,
                    "cached_tokens": 11,
                    "generation_tokens": 9,
                    "ttft_ms": 10.0,
                    "dur_ms": 20.0,
                    "stream": false,
                    "client": "omp",
                    "peer": "127.0.0.1",
                    "router_id": "routed-id-123"
                }
            ]
        })
        .to_string();

        let ba = make_backend("A", "127.0.0.1", 11311);
        let bb = make_backend("B", "127.0.0.1", 11312);

        let rep_a = fetch_via_duplex_server(
            &ba,
            Some("secret-key"),
            200,
            payload_a.clone(),
            Some("Bearer secret-key"),
        )
        .await;
        assert!(rep_a.available);
        assert_eq!(rep_a.at, "127.0.0.1:11311");
        assert_eq!(rep_a.via_router, 1);
        assert_eq!(rep_a.total, 2);
        assert_eq!(rep_a.rows.len(), 1);
        assert_eq!(rep_a.rows[0]["id"], 7);
        assert_eq!(rep_a.rows[0]["peer"], "10.0.0.9");
        assert_eq!(rep_a.rows[0]["prompt_tail"], "<user>direct q");

        let rep_b = fetch_via_duplex_server(
            &bb,
            None,
            200,
            json!({"counters": {}}).to_string(),
            None,
        )
        .await;
        assert!(!rep_b.available);
        assert!(rep_b.rows.is_empty());
        assert!(rep_b.note.contains("recent_requests"));

        // Wrong key returns 403
        let rep_403 = fetch_via_duplex_server(
            &ba,
            Some("wrong"),
            200,
            payload_a,
            Some("Bearer secret-key"),
        )
        .await;
        assert!(!rep_403.available);
        assert_eq!(rep_403.note, "/metrics.json answered 403");

        // Unreachable backend returns 502-style server unreachable
        let rep_unreach = direct_rows(&ba, None, Duration::from_millis(50)).await;
        assert!(!rep_unreach.available);
        assert_eq!(rep_unreach.note, "server unreachable");
    }

    #[test]
    fn error_statuses_and_bad_or_deep_json() {
        let b = make_backend("A", "127.0.0.1", 11311);

        let rep_403 = build_direct_report(&b, 403, b"");
        assert!(!rep_403.available);
        assert_eq!(rep_403.note, "/metrics.json answered 403");

        let rep_502 = build_direct_report(&b, 502, b"");
        assert!(!rep_502.available);
        assert_eq!(rep_502.note, "server unreachable");

        let deep_body = format!(
            "{}{}{}}}",
            r#"{"recent_requests":"#,
            "[".repeat(900),
            "]".repeat(900)
        );
        let rep_deep = build_direct_report(&b, 200, deep_body.as_bytes());
        assert!(!rep_deep.available);

        let rep_bad = build_direct_report(&b, 200, b"{bad");
        assert!(!rep_bad.available);
        assert!(rep_bad.note.contains("recent_requests"));
    }

    #[tokio::test]
    async fn case_09_direct_cache_ttl_and_dripping_deadline() {
        let b = make_backend("A", "127.0.0.1", 11311);
        let now_bits = Arc::new(AtomicU64::new(100.0f64.to_bits()));
        let clock_bits = Arc::clone(&now_bits);
        let clock: Arc<dyn Fn() -> f64 + Send + Sync> =
            Arc::new(move || f64::from_bits(clock_bits.load(Ordering::Relaxed)));

        let release = Arc::new(Notify::new());
        let started = Arc::new(Notify::new());
        let fetch_count = Arc::new(AtomicUsize::new(0));

        let rel_clone = Arc::clone(&release);
        let start_clone = Arc::clone(&started);
        let cnt_clone = Arc::clone(&fetch_count);
        let fetcher: FetchFn = Arc::new(move |_backend, _key, _timeout| {
            let rel = Arc::clone(&rel_clone);
            let st = Arc::clone(&start_clone);
            let cnt = Arc::clone(&cnt_clone);
            Box::pin(async move {
                let n = cnt.fetch_add(1, Ordering::SeqCst) + 1;
                st.notify_waiters();
                if n == 1 {
                    let _ = tokio::time::timeout(Duration::from_secs(5), rel.notified()).await;
                }
                (
                    200,
                    Bytes::from_static(br#"{"recent_requests": [{"id": 1, "router_id": null}]}"#),
                )
            })
        });

        let cache = DirectCache::with_hooks(
            vec![b],
            None,
            2.0,
            Duration::from_millis(500),
            Duration::from_millis(150),
            fetcher,
            clock,
        );

        let t0 = Instant::now();
        let snap1 = cache.snapshot().await;
        assert!(t0.elapsed() < Duration::from_millis(500));
        assert!(!snap1["A"].available);
        assert!(snap1["A"].note.contains("did not answer"));

        // Cached call within TTL returns immediately without starting another fetch
        let t1 = Instant::now();
        let snap2 = cache.snapshot().await;
        assert!(t1.elapsed() < Duration::from_millis(50));
        assert_eq!(snap2["A"].note, snap1["A"].note);
        assert_eq!(fetch_count.load(Ordering::SeqCst), 1);

        // Even if TTL expires while the first fetch is still stuck, no duplicate fetch starts
        now_bits.store(102.5f64.to_bits(), Ordering::Relaxed);
        let snap_still_stuck = cache.snapshot().await;
        assert!(!snap_still_stuck["A"].available);
        assert_eq!(fetch_count.load(Ordering::SeqCst), 1);

        // Once the stuck fetch finishes and TTL expires, next poll starts a fresh fetch and recovers
        release.notify_waiters();
        tokio::time::sleep(Duration::from_millis(50)).await;
        now_bits.store(105.0f64.to_bits(), Ordering::Relaxed);
        let snap3 = cache.snapshot().await;
        assert!(snap3["A"].available);
        assert_eq!(snap3["A"].rows.len(), 1);
        assert_eq!(snap3["A"].rows[0]["id"], 1);
        assert_eq!(fetch_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn direct_cache_parallel_poll() {
        let fetcher: FetchFn = Arc::new(|backend, _key, _timeout| {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(150)).await;
                let body = json!({"recent_requests": [{"id": backend.name, "router_id": null}]})
                    .to_string();
                (200, Bytes::from(body))
            })
        });
        let b1 = make_backend("A", "127.0.0.1", 1111);
        let b2 = make_backend("B", "127.0.0.1", 1112);
        let cache = DirectCache::with_hooks(
            vec![b1, b2],
            None,
            2.0,
            Duration::from_secs(1),
            Duration::from_secs(1),
            fetcher,
            Arc::new(unix_now_s),
        );
        let t0 = Instant::now();
        let snap = cache.snapshot().await;
        let elapsed = t0.elapsed();
        assert!(elapsed < Duration::from_millis(280), "elapsed: {:?}", elapsed);
        assert!(snap["A"].available);
        assert!(snap["B"].available);
    }
}
