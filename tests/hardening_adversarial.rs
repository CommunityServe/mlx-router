//! Adversarial, fuzz-style, concurrency, and chaos tests attempting to break `mlx-router` v2.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use http::{HeaderMap, Request};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};

use mlx_router::cluster::admission::{AdmissionQueue, ReqKind};
use mlx_router::cluster::layout::WindowProber;
use mlx_router::cluster::mover::{
    BackendMoverSnapshot, IdleCandidate, MoveKind, MoveTransferExecutor, Mover, MoverHost,
    MoverTuning,
};
use mlx_router::cluster::peer_fetch::{
    AutoTransport, FetchOutcome, PeerFetchCoordinator, RdmaTransport, RelayTransport,
};
use mlx_router::cluster::switcher::{SwitchController, SwitchHost, SwitchTuning};
use mlx_router::cluster::watchdog::{DefaultWatchdogHost, ProgressWatchdog};
use mlx_router::proxy::relay::{extract_usage_counts, UsageTail};
use mlx_router::proxy::{spawn_test_server, ProxyState};
use mlx_router::router::{raw_cache_variant, HealthProber, Router};
use mlx_router::types::{
    unix_now_s, BackendSpec, InternalApi, MoverConfig, NodeMetrics, PeerFetchResult, PromptCredit,
    RawProgressCounters, SamplerApi, SwitcherConfig, TransportMode, WatchdogConfig,
};

fn make_spec(name: &str, port: u16, box_name: &str) -> BackendSpec {
    BackendSpec {
        name: name.to_string(),
        url: format!("http://127.0.0.1:{port}"),
        scheme: "http".to_string(),
        host: "127.0.0.1".to_string(),
        port,
        box_name: box_name.to_string(),
        mem_total_gb: Some(256.0),
        chip: None,
        cpu_cores: None,
        gpu_cores: None,
    }
}

async fn send_raw_http(addr: SocketAddr, raw: &[u8]) -> std::io::Result<String> {
    let mut sock = TcpStream::connect(addr).await?;
    sock.write_all(raw).await?;
    let mut out = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(2), sock.read_to_end(&mut out)).await;
    Ok(String::from_utf8_lossy(&out).into_owned())
}

async fn http_req(
    addr: SocketAddr,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> Result<(u16, HeaderMap, Vec<u8>), String> {
    let stream = TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut b = Request::builder()
        .method(method)
        .uri(uri)
        .header(http::header::HOST, addr.to_string());
    for &(k, v) in headers {
        b = b.header(k, v);
    }
    let payload = body.map(Bytes::copy_from_slice).unwrap_or_default();
    if body.is_some() {
        b = b.header(http::header::CONTENT_LENGTH, payload.len().to_string());
    }
    let req = b.body(Full::new(payload)).map_err(|e| e.to_string())?;
    let resp = sender.send_request(req).await.map_err(|e| e.to_string())?;
    let status = resp.status().as_u16();
    let hdrs = resp.headers().clone();
    let collected = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    Ok((status, hdrs, collected.to_bytes().to_vec()))
}

// ---------------------------------------------------------------------------
// 1. Watchdog clock-epoch mismatch (wall-clock Sampler vs monotonic Watchdog)
// ---------------------------------------------------------------------------

struct WallClockMockSampler {
    data: Mutex<HashMap<String, RawProgressCounters>>,
}

impl SamplerApi for WallClockMockSampler {
    fn snapshot(&self) -> Value {
        json!({})
    }
    fn node_metrics(&self, _box_name: &str) -> Option<NodeMetrics> {
        None
    }
    fn raw_progress(&self, backend_name: &str) -> Option<RawProgressCounters> {
        self.data.lock().unwrap().get(backend_name).copied()
    }
}

#[tokio::test]
async fn watchdog_wall_clock_sampler_vs_monotonic_clock_http_fallback_detects_stall() {
    let dir = TempDir::new().unwrap();

    // Start a real local /metrics.json HTTP server returning frozen progress with inflight=1.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let http_hits = Arc::new(AtomicUsize::new(0));
    let hits_c = Arc::clone(&http_hits);
    let server_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let hits_cc = Arc::clone(&hits_c);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                hits_cc.fetch_add(1, Ordering::Relaxed);
                let body = json!({
                    "gauges": {
                        "requests_running": 1,
                        "requests_waiting": 0,
                        "requests_prefilling": 0,
                        "generation_tokens_live": 5,
                        "prefill_tokens_live": 0
                    },
                    "counters": {
                        "generation_tokens_total": 100,
                        "prefill_tokens_total": 50
                    }
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    // Sampler uses unix wall clock (~1.79e9), while Watchdog uses monotonic clock starting at 1.0!
    let sampler = Arc::new(WallClockMockSampler {
        data: Mutex::new(HashMap::new()),
    });
    let wall_ts = unix_now_s();
    sampler.data.lock().unwrap().insert(
        "S1".to_string(),
        RawProgressCounters {
            fetched_at: wall_ts,
            inflight: 1,
            prefilling: 0,
            progress_sum: 155,
        },
    );

    let mono_now = Arc::new(Mutex::new(1.0f64));
    let mono_c = Arc::clone(&mono_now);
    let wd = ProgressWatchdog::new(
        vec![make_spec("S1", port, "studio1")],
        dir.path(),
        BTreeMap::new(),
        WatchdogConfig {
            enabled: true,
            poll_s: 1.0,
            stall_s: 10.0,
            prefill_stall_s: 30.0,
        },
        Some(sampler.clone()),
        None,
        Arc::new(DefaultWatchdogHost),
        None,
    )
    .with_clock(Arc::new(move || *mono_c.lock().unwrap()))
    .with_http_fallback(true);

    // Tick 1: sampler sample accepted (wall_ts ~ 1.79e9, mono_now = 1.0).
    assert!(wd.check_once().await.is_empty());
    assert_eq!(http_hits.load(Ordering::Relaxed), 0);

    // Sampler now freezes (fetched_at stays at wall_ts).
    // Advance monotonic clock past 3 * poll_s (= 3s) AND past stall_s (= 10s).
    *mono_now.lock().unwrap() = 12.0;
    let stalled = wd.check_once().await;
    assert_eq!(stalled, vec!["S1"], "HTTP fallback must detect stall despite wall-clock vs monotonic epoch gap");
    assert!(http_hits.load(Ordering::Relaxed) >= 1);
    assert!(dir.path().join("restart.studio1").exists());

    // Now suppose sampler returns None (e.g. timeout): HTTP fallback must STILL work!
    sampler.data.lock().unwrap().remove("S1");
    *mono_now.lock().unwrap() = 25.0;
    let stalled2 = wd.check_once().await;
    assert_eq!(stalled2, vec!["S1"]);

    server_task.abort();
}

// ---------------------------------------------------------------------------
// 2. Anthropic streaming SSE usage across > 16 KB stream (evicting message_start)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn anthropic_streaming_sse_usage_preserved_across_long_stream() {
    // Unit-level UsageTail check with chunk boundaries splitting SSE lines.
    let mut tail = UsageTail::new(true);
    let start_evt = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"usage\":{\"input_tokens\":12345,\"cache_read_input_tokens\":10000,\"output_tokens\":1}}}\n\n";
    // Feed in awkward 7-byte slices to stress cross-chunk line buffering.
    for chunk in start_evt.as_bytes().chunks(7) {
        tail.feed(chunk);
    }
    // Feed 20 KB of content deltas (way larger than USAGE_TAIL_BYTES = 8192).
    let delta_evt = format!(
        "event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"delta\":{{\"type\":\"text_delta\",\"text\":\"{}\"}}}}\n\n",
        "x".repeat(256)
    );
    for _ in 0..80 {
        tail.feed(delta_evt.as_bytes());
    }
    let end_evt = "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":678}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
    for chunk in end_evt.as_bytes().chunks(11) {
        tail.feed(chunk);
    }

    let usage = tail.usage().expect("merged anthropic usage");
    let (pt, ct, ctok) = extract_usage_counts(Some(&usage));
    assert_eq!(pt, Some(12345));
    assert_eq!(ct, Some(10000));
    assert_eq!(ctok, Some(678));

    // Full proxy roundtrip verifying /requests.json records all 3 Anthropic streaming token counts!
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bport = backend.local_addr().unwrap().port();
    let btask = tokio::spawn(async move {
        let Ok((mut sock, _)) = backend.accept().await else {
            return;
        };
        let mut buf = [0u8; 4096];
        let _ = sock.read(&mut buf).await;
        let mut sse = String::new();
        sse.push_str(start_evt);
        for _ in 0..60 {
            sse.push_str(&delta_evt);
        }
        sse.push_str(end_evt);
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            sse.len(),
            sse
        );
        let _ = sock.write_all(resp.as_bytes()).await;
    });

    let router = Router::builder(vec![make_spec("S1", bport, "studio1")]).build();
    let state = Arc::new(ProxyState::new(Arc::clone(&router)));
    let (addr, tx, handle) = spawn_test_server(state).await;

    let body = br#"{"model":"claude","stream":true,"messages":[{"role":"user","content":"hello anthropic"}]}"#;
    let (st, _, _) = http_req(addr, "POST", "/v1/messages", &[], Some(body))
        .await
        .unwrap();
    assert_eq!(st, 200);
    tokio::time::sleep(Duration::from_millis(30)).await;

    let (_, _, req_raw) = http_req(addr, "GET", "/requests.json?limit=1", &[], None)
        .await
        .unwrap();
    let req_json: Value = serde_json::from_slice(&req_raw).unwrap();
    let row = &req_json["recent"][0];
    assert_eq!(row["prompt_tokens"], 12345);
    assert_eq!(row["cached_tokens"], 10000);
    assert_eq!(row["completion_tokens"], 678);

    let _ = tx.send(true);
    let _ = handle.await;
    btask.abort();
}

// ---------------------------------------------------------------------------
// 3. HEAD requests + wire-protocol torture + security & OOM protections
// ---------------------------------------------------------------------------

#[tokio::test]
async fn proxy_head_request_does_not_false_cut_and_wire_torture_holds() {
    let seen_headers: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_c = Arc::clone(&seen_headers);

    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bport = backend.local_addr().unwrap().port();
    let btask = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = backend.accept().await else {
                break;
            };
            let seen_cc = Arc::clone(&seen_c);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65536];
                let Ok(n) = sock.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let raw = String::from_utf8_lossy(&buf[..n]).into_owned();
                seen_cc.lock().unwrap().push(raw.clone());
                let first_line = raw.lines().next().unwrap_or("");

                if first_line.starts_with("HEAD ") {
                    // RFC 9110: HEAD response includes Content-Length: 500 and ZERO body bytes!
                    let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 500\r\nX-DS41-Group: upstream-dup\r\nConnection: X-Upstream-Hop, close\r\nX-Upstream-Hop: secret\r\n\r\n";
                    let _ = sock.write_all(resp.as_bytes()).await;
                    return;
                }
                if first_line.contains("/huge-400") {
                    // Send a 400 with Content-Length: 10000000 (10 MB > 4 MB cap).
                    let resp = "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: 10000000\r\nConnection: close\r\n\r\n{\"error\":\"huge\"}";
                    let _ = sock.write_all(resp.as_bytes()).await;
                    return;
                }
                if first_line.contains("/metrics.json") {
                    // Valid metrics JSON with normal headers.
                    let body = r#"{"ok":true}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    return;
                }
                let body = r#"{"ok":true}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nX-DS41-Group: upstream-dup\r\nConnection: X-Upstream-Hop, close\r\nX-Upstream-Hop: leak\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    let router = Router::builder(vec![make_spec("S1", bport, "studio1")]).build();
    let state = Arc::new(ProxyState::new(Arc::clone(&router)));
    let (addr, tx, handle) = spawn_test_server(state).await;

    // 1. HEAD request with upstream Content-Length: 500 must return 200 without cut!
    let (st, hdrs, body) = http_req(addr, "HEAD", "/v1/models", &[], None)
        .await
        .unwrap();
    assert_eq!(st, 200);
    assert!(body.is_empty());
    assert_eq!(hdrs.get("content-length").unwrap(), "500");
    assert_eq!(hdrs.get_all("x-ds41-group").iter().count(), 1);
    assert_eq!(hdrs.get("x-ds41-group").unwrap(), "S1");
    assert!(hdrs.get("x-upstream-hop").is_none());
    tokio::time::sleep(Duration::from_millis(20)).await;
    let rep = router.report(&mlx_router::types::NoopCluster);
    assert_eq!(rep["groups"]["S1"]["cut"], 0, "HEAD must never trigger cut");

    // 2. Dynamic Connection hop-by-hop header stripped in BOTH directions + no duplicate X-DS41-Group.
    let (st, hdrs, _) = http_req(
        addr,
        "GET",
        "/v1/models",
        &[("Connection", "X-Client-Hop"), ("X-Client-Hop", "must-strip")],
        None,
    )
    .await
    .unwrap();
    assert_eq!(st, 200);
    assert_eq!(hdrs.get_all("x-ds41-group").iter().count(), 1);
    assert!(hdrs.get("x-upstream-hop").is_none());
    {
        let last_seen = seen_headers.lock().unwrap().last().unwrap().to_ascii_lowercase();
        assert!(
            !last_seen.contains("x-client-hop"),
            "dynamic Connection hop header leaked to backend: {last_seen}"
        );
    }

    // 3. CONNECT rejected with 405 and never forwarded to backend.
    let before_count = seen_headers.lock().unwrap().len();
    let raw_connect = send_raw_http(addr, b"CONNECT evil.com:443 HTTP/1.1\r\nHost: evil.com:443\r\n\r\n")
        .await
        .unwrap();
    assert!(raw_connect.starts_with("HTTP/1.1 405"), "got: {raw_connect}");
    assert_eq!(seen_headers.lock().unwrap().len(), before_count);

    // 4. Oversized Content-Length (> 256 MiB) rejected immediately with 413 without OOM.
    let raw_big = send_raw_http(
        addr,
        b"POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: 999999999999\r\n\r\n",
    )
    .await
    .unwrap();
    assert!(raw_big.starts_with("HTTP/1.1 413"), "got: {raw_big}");

    // 5. Chunked PUT and PATCH rejected with 400 + Connection: close.
    for meth in ["PUT", "PATCH"] {
        let req = format!(
            "{meth} /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
        );
        let resp = send_raw_http(addr, req.as_bytes()).await.unwrap();
        assert!(resp.starts_with("HTTP/1.1 400"), "{meth} got: {resp}");
    }

    // 6. Path traversal & encoding bypass attempts against /v1/cache, /v1/internal, /dashboard.
    let before_sec = seen_headers.lock().unwrap().len();
    for evil_path in [
        "/v1/cache",
        "/v1/CACHE/rdma/offer",
        "/v1/chat/../cache/import",
        "/v1/%69nternal/mode",
        "//v1/internal/drain",
        "/dashboard/../../etc/passwd",
        "/dashboard/%2e%2e/secret",
    ] {
        let (st, _, _) = http_req(addr, "GET", evil_path, &[], None).await.unwrap();
        assert_eq!(st, 404, "expected 404 for {evil_path}");
    }
    assert_eq!(
        seen_headers.lock().unwrap().len(),
        before_sec,
        "blocked security paths must never reach backend"
    );

    // 7. Oversized upstream 400 (> 4 MiB) aborts cleanly as truncated without OOM.
    let res_huge_400 = http_req(addr, "POST", "/huge-400", &[], Some(b"{}")).await;
    assert!(res_huge_400.is_err(), "oversized 400 must abort cleanly as truncated");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(router.total_inflight(), 0);

    // 8. Malformed UTF-8, invalid \u escapes, and deeply nested JSON never panic.
    let invalid_u = br#"{"model":"\uZZZZ","messages":[{"role":"user","content":"hi"}]}"#;
    assert!(raw_cache_variant(invalid_u).is_err());
    let deep_json = format!(
        "{{\"model\":\"m\",\"tools\":{}{}}}",
        "[".repeat(500),
        "]".repeat(500)
    );
    let _ = raw_cache_variant(deep_json.as_bytes());
    let (st_bin, _, _) = http_req(
        addr,
        "POST",
        "/v1/chat/completions",
        &[],
        Some(&[0xff, 0xfe, 0x00, 0x80, b'{']),
    )
    .await
    .unwrap();
    assert_eq!(st_bin, 200);

    let _ = tx.send(true);
    let _ = handle.await;
    btask.abort();
}

// ---------------------------------------------------------------------------
// 4. Client disconnect during slow upstream prefill cancels immediately
// ---------------------------------------------------------------------------

#[tokio::test]
async fn client_disconnect_mid_prefill_cancels_upstream_and_releases_inflight() {
    let upstream_closed = Arc::new(AtomicBool::new(false));
    let closed_c = Arc::clone(&upstream_closed);

    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bport = backend.local_addr().unwrap().port();
    let btask = tokio::spawn(async move {
        let Ok((mut sock, _)) = backend.accept().await else {
            return;
        };
        let mut buf = [0u8; 4096];
        let _ = sock.read(&mut buf).await;
        // Simulate a slow 10s prefill while checking if router closed the upstream connection.
        let mut probe = [0u8; 16];
        let _ = tokio::time::timeout(Duration::from_secs(5), sock.read(&mut probe)).await;
        closed_c.store(true, Ordering::Release);
    });

    let router = Router::builder(vec![make_spec("S1", bport, "studio1")]).build();
    let state = Arc::new(
        ProxyState::new(Arc::clone(&router)).with_read_timeout(Duration::from_secs(10)),
    );
    let (addr, tx, handle) = spawn_test_server(state).await;

    let t0 = Instant::now();
    {
        let mut sock = TcpStream::connect(addr).await.unwrap();
        let body = br#"{"messages":[{"role":"user","content":"slow prefill"}]}"#;
        let req = format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        sock.write_all(req.as_bytes()).await.unwrap();
        sock.write_all(body).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(router.total_inflight(), 1);
        // Client disconnects abruptly!
        drop(sock);
    }

    // Router must detect client disconnect, drop upstream socket, and release inflight quickly (< 500ms).
    let mut released = false;
    for _ in 0..30 {
        if router.total_inflight() == 0 && upstream_closed.load(Ordering::Acquire) {
            released = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        released,
        "inflight={} upstream_closed={} after {:?}",
        router.total_inflight(),
        upstream_closed.load(Ordering::Acquire),
        t0.elapsed()
    );
    assert!(t0.elapsed() < Duration::from_secs(1));

    let (_, _, req_raw) = http_req(addr, "GET", "/requests.json?limit=1", &[], None)
        .await
        .unwrap();
    let req_json: Value = serde_json::from_slice(&req_raw).unwrap();
    assert_eq!(req_json["inflight"], json!([]));
    assert_eq!(req_json["recent"][0]["client_gone"], true);

    let _ = tx.send(true);
    let _ = handle.await;
    btask.abort();
}

// ---------------------------------------------------------------------------
// 5. Concurrent /health and /stats.json probing with slow backends
// ---------------------------------------------------------------------------

struct SlowAndFastProber;

#[async_trait]
impl HealthProber for SlowAndFastProber {
    async fn probe(&self, backend: &BackendSpec) -> Result<(), String> {
        if backend.name == "FAST" {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok(())
        } else {
            tokio::time::sleep(Duration::from_millis(300)).await;
            Err("slow".to_string())
        }
    }
}

#[tokio::test]
async fn any_healthy_and_stats_probe_concurrently() {
    let router = Router::builder(vec![
        make_spec("SLOW1", 1, "studio1"),
        make_spec("SLOW2", 2, "studio2"),
        make_spec("SLOW3", 3, "studio3"),
        make_spec("FAST", 4, "studio4"),
    ])
    .prober(Arc::new(SlowAndFastProber))
    .build();

    let t0 = Instant::now();
    assert!(router.any_healthy().await);
    assert!(
        t0.elapsed() < Duration::from_millis(150),
        "any_healthy waited sequentially for slow backends: {:?}",
        t0.elapsed()
    );

    let t1 = Instant::now();
    let _ = router.stats_v1().await;
    // 3 slow backends @ 300ms concurrently = ~300ms (sequential would be >= 900ms).
    assert!(
        t1.elapsed() < Duration::from_millis(600),
        "stats probed backends sequentially: {:?}",
        t1.elapsed()
    );
}

// ---------------------------------------------------------------------------
// 6. WindowProber unbounded cache DoS resistance + invalid Content-Type safety
// ---------------------------------------------------------------------------

#[tokio::test]
async fn window_prober_unknown_nodes_do_not_grow_cache_and_bad_ctype_does_not_panic() {
    let dir = TempDir::new().unwrap();
    let prober = WindowProber::new(
        dir.path().to_path_buf(),
        BTreeMap::new(),
        BTreeMap::from([("studio1".to_string(), "127.0.0.1".to_string())]),
        vec![],
        vec![],
        None,
    );

    for i in 0..500 {
        let (st, _, _) = prober
            .resolve_node_metrics(&format!("attacker-random-node-{i}"))
            .await;
        assert_eq!(st, 404);
    }

    // Verify invalid upstream Content-Type override on /metrics.json?node=... does not panic.
    struct BadCtypeCluster;
    #[async_trait]
    impl mlx_router::types::ClusterApi for BadCtypeCluster {
        async fn node_metrics_override(&self, _box_name: &str) -> Option<(u16, Vec<u8>, String)> {
            Some((
                200,
                b"{\"ok\":true}".to_vec(),
                "application/json\r\nX-Injected: evil".to_string(),
            ))
        }
    }
    let router = Router::builder(vec![make_spec("S1", 9, "studio1")]).build();
    let state = Arc::new(ProxyState::new(router).with_cluster(Arc::new(BadCtypeCluster)));
    let (addr, tx, handle) = spawn_test_server(state).await;

    let (st, hdrs, body) = http_req(addr, "GET", "/metrics.json?node=studio1", &[], None)
        .await
        .unwrap();
    assert_eq!(st, 200);
    assert_eq!(hdrs.get("content-type").unwrap(), "application/octet-stream");
    assert!(hdrs.get("x-injected").is_none());
    assert_eq!(body, b"{\"ok\":true}");

    let _ = tx.send(true);
    let _ = handle.await;
}

// ---------------------------------------------------------------------------
// 7. AdmissionQueue NaN/Inf validation & selective recovery cap
// ---------------------------------------------------------------------------

#[tokio::test]
async fn admission_queue_rejects_non_finite_and_counts_only_recovery_waiters() {
    assert!(AdmissionQueue::new(f64::NAN, 10.0, 20.0, 4).is_err());
    assert!(AdmissionQueue::new(1.0, f64::INFINITY, 20.0, 4).is_err());
    assert!(AdmissionQueue::new(1.0, 10.0, f64::NEG_INFINITY, 4).is_err());

    let q = Arc::new(AdmissionQueue::new(1.0, 2.0, 2.0, 1).unwrap());
    q.begin_hold();

    // Park 1 Switch waiter.
    let (_tx_s, rx_s) = oneshot::channel();
    let qs = Arc::clone(&q);
    let hs = tokio::spawn(async move { qs.wait(ReqKind::Switch, rx_s).await });
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(q.waiter_count(), 1);
    assert_eq!(q.recovery_waiter_count(), 0);

    // 1st Recovery waiter MUST succeed (recover_hold_max=1 counts Recovery waiters, not Switch waiters).
    let (_tx_r1, rx_r1) = oneshot::channel();
    let qr = Arc::clone(&q);
    let hr1 = tokio::spawn(async move { qr.wait(ReqKind::Recovery, rx_r1).await });
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(q.recovery_waiter_count(), 1);

    // 2nd Recovery waiter hits recover_hold_full.
    let (_tx_r2, rx_r2) = oneshot::channel();
    assert_eq!(
        q.wait(ReqKind::Recovery, rx_r2).await,
        Err("recover_hold_full".to_string())
    );

    q.release_all();
    assert!(hs.await.unwrap().is_ok());
    assert!(hr1.await.unwrap().is_ok());
}

// ---------------------------------------------------------------------------
// 8. SwitchController concurrency races + async preimport on current_thread runtime
// ---------------------------------------------------------------------------

struct MockSwitchInternal {
    quarantined_s2: AtomicBool,
    drain_delay_ms: AtomicUsize,
    boxes: Mutex<HashMap<String, (String, String, String, u64)>>,
}

impl MockSwitchInternal {
    fn new() -> Self {
        let mut boxes = HashMap::new();
        for name in ["S1", "S2"] {
            boxes.insert(
                name.to_string(),
                ("tp1".to_string(), "idle".to_string(), "none".to_string(), 0),
            );
        }
        Self {
            quarantined_s2: AtomicBool::new(false),
            drain_delay_ms: AtomicUsize::new(0),
            boxes: Mutex::new(boxes),
        }
    }
}

#[async_trait]
impl InternalApi for MockSwitchInternal {
    async fn call(
        &self,
        backend: &BackendSpec,
        _method: &str,
        path: &str,
        payload: Option<&Value>,
        _timeout: Duration,
    ) -> (u16, Option<Value>, Option<String>) {
        let delay_ms = if path.ends_with("/drain") {
            self.drain_delay_ms.load(Ordering::Acquire)
        } else {
            0
        };
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms as u64)).await;
        }
        let arg_n = payload
            .and_then(|p| p.get("n"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let mut map = self.boxes.lock().unwrap();
        if path.ends_with("/tp1") {
            for e in map.values_mut() {
                e.0 = "tp1".to_string();
                e.1 = "released".to_string();
                e.2 = "none".to_string();
                e.3 = arg_n.max(e.3);
            }
        } else {
            let entry = map.get_mut(&backend.name).unwrap();
            if path.ends_with("/drain") {
                entry.3 = arg_n;
                entry.1 = "draining".to_string();
            } else if path.ends_with("/tp4") {
                entry.0 = "tp4".to_string();
                entry.1 = "formed".to_string();
                entry.2 = "leader".to_string();
                entry.3 = arg_n;
            } else if path.ends_with("/join") {
                entry.0 = "tp4".to_string();
                entry.1 = "formed".to_string();
                entry.2 = "follower".to_string();
                entry.3 = arg_n;
            } else if path.ends_with("/abort") {
                entry.0 = "tp1".to_string();
                entry.1 = "aborted".to_string();
                entry.2 = "none".to_string();
                entry.3 = arg_n.max(entry.3);
            }
        }
        let entry = map.get(&backend.name).unwrap();
        let quarantined =
            backend.name == "S2" && self.quarantined_s2.load(Ordering::Acquire);
        let mut rep = json!({
            "mode": entry.0,
            "n": entry.3,
            "high_water": entry.3,
            "state": entry.1,
            "role": entry.2,
            "peers": if entry.0 == "tp4" { 1 } else { 0 },
            "progress": null,
            "quarantined": quarantined,
            "admitting": !quarantined,
            "in_flight": 0,
            "stalled_ms": 0,
            "failure": "none",
            "failure_rank": null,
            "clock_ms": (unix_now_s() * 1000.0) as i64,
            "room_mib": 32768,
            "build_id": "b1",
            "cache_rdma": true,
        });
        if path.ends_with("/drain") {
            rep.as_object_mut()
                .unwrap()
                .insert("drained".into(), json!(true));
        }
        (200, Some(rep), None)
    }

    fn current_key(&self) -> Option<String> {
        Some("k".to_string())
    }
}

struct AsyncPreimportHost {
    preimports: AtomicUsize,
}

#[async_trait]
impl SwitchHost for AsyncPreimportHost {
    async fn preimport(&self, _leader: &BackendSpec, _budget_s: f64) -> Value {
        tokio::time::sleep(Duration::from_millis(5)).await;
        self.preimports.fetch_add(1, Ordering::Relaxed);
        json!({"enabled": true, "candidates": 0, "moved": 0, "cold": 0})
    }
    fn log_event(&self, _event: Value) {}
}

#[tokio::test] // Single-threaded current_thread runtime! Previously panicked with block_in_place!
async fn switcher_async_preimport_on_current_thread_and_tp1_only_never_lands_on_tp4() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("switch.on"), "").unwrap();

    let backends = vec![
        make_spec("S1", 11301, "studio1"),
        make_spec("S2", 11302, "studio2"),
    ];
    let internal = Arc::new(MockSwitchInternal::new());
    let admission = Arc::new(AdmissionQueue::new(0.5, 1.0, 2.0, 8).unwrap());
    let host = Arc::new(AsyncPreimportHost {
        preimports: AtomicUsize::new(0),
    });

    let sw = Arc::new(
        SwitchController::new(
            backends,
            dir.path(),
            SwitcherConfig {
                enabled: true,
                leader: Some("S1".to_string()),
                up_stable_s: 0.0,
                calm_s: 0.0,
                prompt_calm_s: 0.0,
                backoff_s: 0.0,
                hold_max_s: 0.5,
                down_drain_s: 1.0,
                recover_hold_s: 2.0,
                recover_hold_max: 8,
                tp4_floor_mib: 16384,
                hold_s: 30.0,
                tp2_floor_mib: 16384,
                min_group_size: 1,
                mixed_min_group_size: 1,
                groups: None,
                solver: mlx_router::solver::SolverConfig::default(),
            },
            BTreeMap::new(),
            internal.clone(),
            Arc::clone(&admission),
            host.clone(),
        )
        .with_tuning(SwitchTuning {
            drain_s: 0.2,
            down_s: 0.5,
            formation_deadline_ms: 250,
            ..SwitchTuning::default()
        }),
    );

    // 1. Quarantined S2 must NOT pass form_group!
    internal.quarantined_s2.store(true, Ordering::Release);
    sw.tick().await;
    assert_eq!(sw.layout_mode_n().0, "tp1");

    // 2. Healthy S1+S2 steps up to TP4 cleanly on current_thread runtime with async preimport!
    internal.quarantined_s2.store(false, Ordering::Release);
    sw.tick().await;
    assert_eq!(sw.layout_mode_n().0, "tp4");
    assert_eq!(host.preimports.load(Ordering::Relaxed), 1);

    // 3. TP1-only request arriving while TP1->TP4 step-up hold is active must NEVER land on TP4:
    //    `run_up` holds admission during `/drain`, ablation request parks on the hold, `run_up`
    //    completes into TP4 and releases hold -> waiter must re-enter prompt wait, NOT return in TP4!
    assert_eq!(sw.run_down("reset").await, "ok");
    assert_eq!(sw.layout_mode_n().0, "tp1");

    internal.drain_delay_ms.store(60, Ordering::Release);
    let sw_up = Arc::clone(&sw);
    let up_task = tokio::spawn(async move { sw_up.run_up(false).await });
    // Wait until `run_up` has acquired the admission hold.
    for _ in 0..40 {
        if admission.hold_active() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(admission.hold_active(), "run_up should be holding admission during drain");

    let sw_w = Arc::clone(&sw);
    let waiter = tokio::spawn(async move {
        sw_w.wait_admission(Some("ablation".to_string()), None).await
    });

    assert_eq!(up_task.await.unwrap(), "ok");
    internal.drain_delay_ms.store(0, Ordering::Release);
    assert_eq!(sw.layout_mode_n().0, "tp4");
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        !waiter.is_finished(),
        "TP1-only ablation waiter must not be admitted onto TP4!"
    );
    // Next tick sees the prompt waiter and steps TP4 down to TP1, waking the waiter cleanly!
    sw.tick().await;
    assert_eq!(sw.layout_mode_n().0, "tp1");
    assert!(waiter.await.unwrap().is_ok());

    // 4. Stress-test lost-wakeup freedom on TP4 -> TP1 transition while prompt waiter registers.
    for _ in 0..10 {
        std::fs::write(dir.path().join("switch.on"), "").unwrap();
        assert_eq!(sw.run_up(false).await, "ok");
        assert_eq!(sw.layout_mode_n().0, "tp4");

        let sw1 = Arc::clone(&sw);
        let sw2 = Arc::clone(&sw);
        let (r_wait, r_down) = tokio::join!(
            async move { sw1.wait_admission(Some("ablation".to_string()), None).await },
            async move { sw2.run_down("race").await }
        );
        assert_eq!(r_down, "ok");
        assert!(
            r_wait.is_ok(),
            "lost wakeup in SwitchController::wait_admission: {r_wait:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// 9. Mover preimport lost-wakeup stress + max_concurrent > 1 shutdown leak test
// ---------------------------------------------------------------------------

struct FastMoverHost {
    dir: PathBuf,
    backends: Vec<BackendSpec>,
    home: Mutex<HashMap<String, String>>,
    inflight: Mutex<HashMap<String, usize>>,
}

impl MoverHost for FastMoverHost {
    fn layout_dir(&self) -> &Path {
        &self.dir
    }
    fn fetch_enabled(&self) -> bool {
        true
    }
    fn backends(&self) -> Vec<BackendMoverSnapshot> {
        let inf = self.inflight.lock().unwrap();
        self.backends
            .iter()
            .map(|spec| BackendMoverSnapshot {
                spec: spec.clone(),
                down: false,
                drained: false,
                admits: true,
                tp_width: 1,
                inflight: inf.get(&spec.name).copied().unwrap_or(0),
                routed: 0,
                active_sessions: 0,
            })
            .collect()
    }
    fn table_home(&self, key: &str) -> Option<String> {
        self.home.lock().unwrap().get(key).cloned()
    }
    fn export_sid(&self, key: &str) -> Option<String> {
        Some(key.to_string())
    }
    fn session_size(&self, _key: &str) -> Option<u64> {
        Some(1024)
    }
    fn active_session_keys(&self, _backend_name: &str, _max_age_s: f64) -> Vec<String> {
        Vec::new()
    }
    fn idle_candidates(
        &self,
        _backend_name: &str,
        _max_age_s: f64,
        _exclude: &HashSet<String>,
    ) -> Vec<IdleCandidate> {
        Vec::new()
    }
    fn preimport_candidates(
        &self,
        leader_name: &str,
        _max_age_s: f64,
    ) -> (Vec<(String, IdleCandidate)>, usize) {
        let map = self.home.lock().unwrap();
        let items = map
            .iter()
            .filter(|(_, h)| h.as_str() != leader_name)
            .map(|(k, h)| {
                (
                    h.clone(),
                    IdleCandidate {
                        key: k.clone(),
                        tokens: Some(1024),
                        last: unix_now_s(),
                    },
                )
            })
            .collect();
        (items, 0)
    }
    fn acquire_inflight(&self, backend_name: &str) {
        *self
            .inflight
            .lock()
            .unwrap()
            .entry(backend_name.to_string())
            .or_insert(0) += 1;
    }
    fn release_inflight(&self, backend_name: &str) {
        let mut map = self.inflight.lock().unwrap();
        if let Some(v) = map.get_mut(backend_name) {
            *v = v.saturating_sub(1);
        }
    }
    fn snapshot_credit(&self, _key: &str, _sid: &str, _src: &str) -> Option<PromptCredit> {
        None
    }
    fn commit_flip(
        &self,
        key: &str,
        src: &str,
        dst: &str,
        _sid: &str,
        _credit: Option<PromptCredit>,
    ) -> bool {
        let mut map = self.home.lock().unwrap();
        if map.get(key).map(String::as_str) == Some(src) {
            map.insert(key.to_string(), dst.to_string());
            true
        } else {
            false
        }
    }
    fn auth_headers(&self) -> HeaderMap {
        HeaderMap::new()
    }
    fn log_event(&self, _entry: Value) {}
}

struct InstantMoveExecutor {
    delay: Duration,
}

#[async_trait]
impl MoveTransferExecutor for InstantMoveExecutor {
    async fn execute_move(
        &self,
        _key: &str,
        _sid: &str,
        _src: &BackendSpec,
        _dst: &BackendSpec,
        _auth_headers: &HeaderMap,
        _timeout: Duration,
    ) -> PeerFetchResult {
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        PeerFetchResult {
            ok: true,
            transport: "rdma".to_string(),
            stage: None,
            outcome: "imported".to_string(),
            message: String::new(),
            bytes: 1024,
            offer_ms: Some(0.1),
            transfer_ms: Some(0.1),
            attach_ms: Some(0.1),
            total_ms: 0.3,
            terminal: false,
            memory_refused: false,
            duplicate: false,
        }
    }
}

#[tokio::test]
async fn mover_preimport_never_loses_wakeup_and_concurrent_shutdown_does_not_leak_inflight() {
    let dir = TempDir::new().unwrap();
    let backends = vec![
        make_spec("S1", 11301, "studio1"),
        make_spec("S2", 11302, "studio2"),
    ];
    let host = Arc::new(FastMoverHost {
        dir: dir.path().to_path_buf(),
        backends: backends.clone(),
        home: Mutex::new(HashMap::new()),
        inflight: Mutex::new(HashMap::new()),
    });

    // 1. Preimport lost-wakeup stress (30 rounds with 5s budget must finish in < 1s total).
    let mover = Arc::new(Mover::with_tuning(
        MoverConfig {
            enabled: true,
            interval_s: 10.0,
            max_concurrent: 1,
        },
        MoverTuning::default(),
        host.clone(),
        Arc::new(InstantMoveExecutor {
            delay: Duration::ZERO,
        }),
    ));
    let (tx, rx) = watch::channel(false);
    let runner = tokio::spawn(Arc::clone(&mover).run(rx));

    let t0 = Instant::now();
    for i in 0..30 {
        host.home
            .lock()
            .unwrap()
            .insert(format!("k{i}"), "S2".to_string());
        let rep = mover.preimport("S1", Duration::from_secs(5)).await;
        assert_eq!(rep.moved, 1);
    }
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "Mover::preimport stalled (lost wakeup): {:?}",
        t0.elapsed()
    );
    let _ = tx.send(true);
    let _ = runner.await;

    // 2. max_concurrent = 2 shutdown while 3rd move waits for permit must not leak inflight!
    let host2 = Arc::new(FastMoverHost {
        dir: dir.path().to_path_buf(),
        backends,
        home: Mutex::new(HashMap::from([
            ("a".to_string(), "S2".to_string()),
            ("b".to_string(), "S2".to_string()),
            ("c".to_string(), "S2".to_string()),
        ])),
        inflight: Mutex::new(HashMap::new()),
    });
    let mover2 = Arc::new(Mover::with_tuning(
        MoverConfig {
            enabled: true,
            interval_s: 10.0,
            max_concurrent: 2,
        },
        MoverTuning::default(),
        host2.clone(),
        Arc::new(InstantMoveExecutor {
            delay: Duration::from_millis(80),
        }),
    ));
    assert!(mover2.enqueue("a", "S2", Some("S1"), MoveKind::Preimport, false));
    assert!(mover2.enqueue("b", "S2", Some("S1"), MoveKind::Preimport, false));
    assert!(mover2.enqueue("c", "S2", Some("S1"), MoveKind::Preimport, false));

    let (tx2, rx2) = watch::channel(false);
    let runner2 = tokio::spawn(Arc::clone(&mover2).run(rx2));
    tokio::time::sleep(Duration::from_millis(20)).await;
    // Shutdown while "c" is popped and blocked on semaphore permit!
    let _ = tx2.send(true);
    let _ = runner2.await;
    // Let the two already-spawned moves finish.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let inf = host2.inflight.lock().unwrap();
    assert_eq!(inf.get("S1").copied().unwrap_or(0), 0, "leaked S1 inflight: {inf:?}");
    assert_eq!(inf.get("S2").copied().unwrap_or(0), 0, "leaked S2 inflight: {inf:?}");
}

// ---------------------------------------------------------------------------
// 10. PeerFetchCoordinator wrong-destination aliasing + Relay u64::MAX overflow
// ---------------------------------------------------------------------------

#[tokio::test]
async fn peer_fetch_different_dst_does_not_false_import_and_huge_content_length_never_panics() {
    // Backend src serves /props and /v1/cache/export with slight delay; dst S2 serves /props and /v1/cache/import 200 OK.
    let props_json = r#"{"settings":{"version":"b1"},"cache_transfer":{"enabled":true,"http":true,"rdma":false}}"#;
    let props_resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        props_json.len(),
        props_json
    );
    let src_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let src_port = src_l.local_addr().unwrap().port();
    let src_props = props_resp.clone();
    let src_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = src_l.accept().await else {
                return;
            };
            let p = src_props.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req_str = String::from_utf8_lossy(&buf[..n]);
                if req_str.starts_with("GET /props ") {
                    let _ = sock.write_all(p.as_bytes()).await;
                } else {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata";
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let dst_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dst_port = dst_l.local_addr().unwrap().port();
    let dst_props = props_resp.clone();
    let dst_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = dst_l.accept().await else {
                return;
            };
            let p = dst_props.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req_str = String::from_utf8_lossy(&buf[..n]);
                if req_str.starts_with("GET /props ") {
                    let _ = sock.write_all(p.as_bytes()).await;
                } else {
                    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}";
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let auto = Arc::new(AutoTransport::new(
        TransportMode::Relay,
        RdmaTransport::new(vec![], None, 5000),
        RelayTransport::new(None, 1),
    ));
    let coord = Arc::new(PeerFetchCoordinator::new(auto, 5.0));

    let s1 = make_spec("S1", src_port, "studio1");
    let s2 = make_spec("S2", dst_port, "studio2");
    let s3 = make_spec("S3", 9, "studio3");

    let c1 = Arc::clone(&coord);
    let c2 = Arc::clone(&coord);
    let (s1_a, s2_a) = (s1.clone(), s2.clone());
    let (s1_b, s3_b) = (s1.clone(), s3.clone());
    let f1 = tokio::spawn(async move {
        c1.fetch_or_wait("same-key", "same-key", &s1_a, &s2_a, &HeaderMap::new(), None, false)
            .await
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    let f2 = tokio::spawn(async move {
        c2.fetch_or_wait("same-key", "same-key", &s1_b, &s3_b, &HeaderMap::new(), None, false)
            .await
    });

    let out1 = f1.await.unwrap();
    let out2 = f2.await.unwrap();
    assert!(out1.is_imported(), "leader S1->S2 should import: {out1:?}");
    assert!(
        !out2.is_imported(),
        "follower targeting S3 must NEVER falsely report imported from S1->S2 flight: {out2:?}"
    );
    match out2 {
        FetchOutcome::WaitedFailed { result, .. } => {
            assert_eq!(result.outcome, "skipped:different_dst");
        }
        other => panic!("expected WaitedFailed(skipped:different_dst), got {other:?}"),
    }
    src_task.abort();
    dst_task.abort();

    // RelayTransport receiving Content-Length: u64::MAX on POST /v1/cache/export with min_bytes_per_s = 1 must NEVER panic!
    let export_reached = Arc::new(AtomicBool::new(false));
    let export_reached_c = Arc::clone(&export_reached);
    let huge_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let huge_port = huge_l.local_addr().unwrap().port();
    let huge_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = huge_l.accept().await else {
                break;
            };
            let reached = Arc::clone(&export_reached_c);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]);
                if head.starts_with("GET /props ") {
                    let body = r#"{"server_version":"v1","cache_transfer":{"enabled":true,"http":true,"rdma":false}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else if head.starts_with("POST /v1/cache/export ") {
                    reached.store(true, Ordering::SeqCst);
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\nshort",
                        u64::MAX
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    let _ = sock
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                }
            });
        }
    });

    let dst_props_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dst_props_port = dst_props_l.local_addr().unwrap().port();
    let dst_props_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = dst_props_l.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let body = r#"{"server_version":"v1","cache_transfer":{"enabled":true,"http":true,"rdma":false}}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    let relay = RelayTransport::new(None, 1);
    let src_huge = make_spec("S1", huge_port, "studio1");
    let dst_ok = make_spec("S2", dst_props_port, "studio2");
    let res = mlx_router::types::CacheTransport::transfer(
        &relay,
        &src_huge,
        &dst_ok,
        "k",
        &HeaderMap::new(),
        tokio::time::Instant::now() + Duration::from_millis(500),
    )
    .await;
    assert!(!res.ok);
    assert!(
        export_reached.load(Ordering::SeqCst),
        "expected oversized-export test to pass /props and reach POST /v1/cache/export (got {res:?})"
    );
    huge_task.abort();
    dst_props_task.abort();
}

// ---------------------------------------------------------------------------
// 11. 64-client concurrent chaos torture test across multi-backend proxy
// ---------------------------------------------------------------------------

#[tokio::test]
async fn chaos_64_concurrent_clients_zero_leaked_inflight_or_panics() {
    let mut specs = Vec::new();
    let mut backend_tasks = Vec::new();
    for idx in 0..3usize {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        specs.push(make_spec(
            &format!("B{idx}"),
            port,
            &format!("studio{}", idx + 1),
        ));
        let counter = Arc::new(AtomicUsize::new(0));
        backend_tasks.push(tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let n_req = counter.fetch_add(1, Ordering::Relaxed);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let Ok(n) = sock.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let raw = String::from_utf8_lossy(&buf[..n]);
                    if raw.starts_with("GET /health ") {
                        let _ = sock
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 15\r\nConnection: close\r\n\r\n{\"status\":\"ok\"}")
                            .await;
                        return;
                    }
                    match (idx + n_req) % 5 {
                        0 => {
                            // Normal JSON 200
                            let body = r#"{"ok":true,"usage":{"prompt_tokens":10,"completion_tokens":5}}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                        }
                        1 => {
                            // SSE stream
                            let _ = sock
                                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
                                .await;
                            tokio::time::sleep(Duration::from_millis(5)).await;
                            let _ = sock
                                .write_all(b"data: {\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":4}}\n\ndata: [DONE]\n\n")
                                .await;
                        }
                        2 => {
                            // 400 memory refusal -> triggers retry on next backend!
                            let body = r#"{"error":{"reason":"memory_refused","message":"full"}}"#;
                            let resp = format!(
                                "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                        }
                        3 => {
                            // Mid-stream truncation (cut)
                            let _ = sock
                                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 200\r\nConnection: close\r\n\r\npartial")
                                .await;
                        }
                        _ => {
                            // Slow response so some clients disconnect mid-flight
                            tokio::time::sleep(Duration::from_millis(30)).await;
                            let body = r#"{"ok":true}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                        }
                    }
                });
            }
        }));
    }

    let router = Router::builder(specs).build();
    let state = Arc::new(
        ProxyState::new(Arc::clone(&router)).with_read_timeout(Duration::from_secs(2)),
    );
    let (addr, tx, handle) = spawn_test_server(state).await;

    let mut client_tasks = Vec::new();
    for i in 0..64usize {
        client_tasks.push(tokio::spawn(async move {
            match i % 6 {
                0..=2 => {
                    let body = format!(
                        "{{\"messages\":[{{\"role\":\"user\",\"content\":\"chaos-{}\"}}]}}",
                        i % 16
                    );
                    let _ = http_req(
                        addr,
                        "POST",
                        "/v1/chat/completions",
                        &[],
                        Some(body.as_bytes()),
                    )
                    .await;
                }
                3 => {
                    // Abrupt client disconnect mid-flight
                    if let Ok(mut sock) = TcpStream::connect(addr).await {
                        let body = format!(
                            "{{\"messages\":[{{\"role\":\"user\",\"content\":\"drop-{i}\"}}]}}"
                        );
                        let req = format!(
                            "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(req.as_bytes()).await;
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        drop(sock);
                    }
                }
                4 => {
                    let (st, _, raw) = http_req(addr, "GET", "/stats.json", &[], None)
                        .await
                        .unwrap();
                    assert_eq!(st, 200);
                    let _: Value = serde_json::from_slice(&raw).unwrap();
                }
                _ => {
                    let (st, _, raw) = http_req(addr, "GET", "/router.json", &[], None)
                        .await
                        .unwrap();
                    assert_eq!(st, 200);
                    let _: Value = serde_json::from_slice(&raw).unwrap();
                }
            }
        }));
    }

    for ct in client_tasks {
        ct.await.expect("client task panicked");
    }

    // Wait briefly for streaming finalizers & client-gone monitors to settle.
    for _ in 0..40 {
        if router.total_inflight() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(
        router.total_inflight(),
        0,
        "inflight leaked after chaos: {:?}",
        router.inflight_snapshot()
    );
    let (st, _, req_raw) = http_req(addr, "GET", "/requests.json?limit=50", &[], None)
        .await
        .unwrap();
    assert_eq!(st, 200);
    let req_json: Value = serde_json::from_slice(&req_raw).unwrap();
    assert_eq!(
        req_json["inflight"],
        json!([]),
        "feed.inflight leaked after chaos"
    );

    let _ = tx.send(true);
    let _ = handle.await;
    for bt in backend_tasks {
        bt.abort();
    }
}

// ---------------------------------------------------------------------------
// 12. HEAD returning 400 Bad Request with Content-Length > 0 must NOT false-cut
// ---------------------------------------------------------------------------

#[tokio::test]
async fn head_400_with_content_length_must_not_false_cut_or_abort() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bport = backend.local_addr().unwrap().port();
    let btask = tokio::spawn(async move {
        let Ok((mut sock, _)) = backend.accept().await else {
            return;
        };
        let mut buf = [0u8; 4096];
        let _ = sock.read(&mut buf).await;
        // RFC 9110 §9.3.2: HEAD 400 response has Content-Length > 0 and 0 body bytes.
        let resp = "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: 42\r\nConnection: close\r\n\r\n";
        let _ = sock.write_all(resp.as_bytes()).await;
    });

    let router = Router::builder(vec![make_spec("S1", bport, "studio1")]).build();
    let state = Arc::new(ProxyState::new(Arc::clone(&router)));
    let (addr, tx, handle) = spawn_test_server(state).await;

    let (st, hdrs, body) = http_req(addr, "HEAD", "/v1/models", &[], None)
        .await
        .expect("HEAD 400 must not abort TCP connection");
    assert_eq!(st, 400);
    assert_eq!(
        hdrs.get(http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok()),
        Some("42"),
        "HEAD 400 must preserve upstream Content-Length"
    );
    assert!(body.is_empty());

    let (_, _, stats_raw) = http_req(addr, "GET", "/stats.json", &[], None)
        .await
        .unwrap();
    let stats: Value = serde_json::from_slice(&stats_raw).unwrap();
    assert_eq!(
        stats["groups"]["S1"]["cut"], 0,
        "HEAD 400 must never increment cut"
    );

    let _ = tx.send(true);
    let _ = handle.await;
    btask.abort();
}

// ---------------------------------------------------------------------------
// 13. Stalled slow-reader client must NOT deadlock RelayBody or leak inflight
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stalled_slow_reader_client_must_not_leak_inflight_or_deadlock_relay() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bport = backend.local_addr().unwrap().port();
    let btask = tokio::spawn(async move {
        let Ok((mut sock, _)) = backend.accept().await else {
            return;
        };
        let mut buf = [0u8; 4096];
        let _ = sock.read(&mut buf).await;
        let hdrs = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
        let _ = sock.write_all(hdrs.as_bytes()).await;
        // Blast enough data (several MB) to completely fill OS TCP send buffer + RelayBody channel(2).
        let big = format!("data: {}\n\n", "A".repeat(128 * 1024));
        let chunk = format!("{:x}\r\n{}\r\n", big.len(), big);
        for _ in 0..64 {
            if sock.write_all(chunk.as_bytes()).await.is_err() {
                break;
            }
        }
        // Cut upstream cleanly/uncleanly without 0\r\n\r\n while client is still stalled.
    });

    let router = Router::builder(vec![make_spec("S1", bport, "studio1")]).build();
    let state = Arc::new(
        ProxyState::new(Arc::clone(&router)).with_read_timeout(Duration::from_millis(200)),
    );
    let (addr, tx, handle) = spawn_test_server(state).await;

    // Connect raw client, send request, read ONLY 16 bytes, then stop reading completely without closing TCP!
    let mut client = TcpStream::connect(addr).await.unwrap();
    let body = br#"{"messages":[{"role":"user","content":"stalled reader"}]}"#;
    let req = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    client.write_all(req.as_bytes()).await.unwrap();
    client.write_all(body).await.unwrap();
    let mut tiny = [0u8; 16];
    let _ = client.read(&mut tiny).await;

    // Wait up to 1.5s while keeping `client` open & unread: inflight MUST drop to 0 once timeout fires.
    let deadline = Instant::now() + Duration::from_millis(1500);
    while router.total_inflight() > 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        router.total_inflight(),
        0,
        "stalled slow-reader client leaked inflight guard indefinitely"
    );

    drop(client);
    let _ = tx.send(true);
    let _ = handle.await;
    btask.abort();
}

// ---------------------------------------------------------------------------
// 14. Client TCP disconnect mid-stream between SSE chunks cancels upstream immediately
// ---------------------------------------------------------------------------

#[tokio::test]
async fn client_disconnect_mid_stream_between_sse_chunks_cancels_upstream_immediately() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bport = backend.local_addr().unwrap().port();
    let upstream_eof = Arc::new(AtomicBool::new(false));
    let upstream_eof_c = Arc::clone(&upstream_eof);

    let btask = tokio::spawn(async move {
        let Ok((mut sock, _)) = backend.accept().await else {
            return;
        };
        let mut buf = [0u8; 4096];
        let _ = sock.read(&mut buf).await;
        // Send headers + first SSE chunk, then go silent for 30s (simulating thinking/pause).
        let first = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n";
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n",
            first.len(),
            first
        );
        let _ = sock.write_all(resp.as_bytes()).await;
        let _ = sock.flush().await;
        let mut rbuf = [0u8; 16];
        if let Ok(Ok(0)) | Ok(Err(_)) =
            tokio::time::timeout(Duration::from_secs(5), sock.read(&mut rbuf)).await
        {
            upstream_eof_c.store(true, Ordering::SeqCst);
        }
    });

    let router = Router::builder(vec![make_spec("S1", bport, "studio1")]).build();
    let state = Arc::new(
        ProxyState::new(Arc::clone(&router)).with_read_timeout(Duration::from_secs(30)),
    );
    let (addr, tx, handle) = spawn_test_server(state).await;

    let mut client = TcpStream::connect(addr).await.unwrap();
    let body = br#"{"stream":true,"messages":[{"role":"user","content":"mid-stream cancel"}]}"#;
    let req = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    client.write_all(req.as_bytes()).await.unwrap();
    client.write_all(body).await.unwrap();

    // Read headers + first SSE chunk, then abruptly close TCP while backend is silent.
    let mut chunk_buf = [0u8; 1024];
    let n = tokio::time::timeout(Duration::from_secs(2), client.read(&mut chunk_buf))
        .await
        .expect("timed out waiting for first chunk")
        .unwrap();
    assert!(n > 0);
    drop(client);

    let deadline = Instant::now() + Duration::from_secs(1);
    while (router.total_inflight() > 0 || !upstream_eof.load(Ordering::SeqCst))
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert_eq!(
        router.total_inflight(),
        0,
        "inflight must release immediately when client disconnects between SSE chunks"
    );
    assert!(
        upstream_eof.load(Ordering::SeqCst),
        "upstream TCP connection must be closed immediately on mid-stream client disconnect"
    );

    let (_, _, req_raw) = http_req(addr, "GET", "/requests.json?limit=1", &[], None)
        .await
        .unwrap();
    let req_json: Value = serde_json::from_slice(&req_raw).unwrap();
    assert_eq!(req_json["recent"][0]["client_gone"], json!(true));

    let _ = tx.send(true);
    let _ = handle.await;
    btask.abort();
}

// ---------------------------------------------------------------------------
// 15. Watchdog HTTP fallback polls every tick once stale & handles fetched_at == 0
// ---------------------------------------------------------------------------

#[tokio::test]
async fn watchdog_http_fallback_polls_every_tick_after_stale_and_handles_zero_fetched_at() {
    let dir = TempDir::new().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let http_hits = Arc::new(AtomicUsize::new(0));
    let hits_c = Arc::clone(&http_hits);
    let server_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let hits_cc = Arc::clone(&hits_c);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                hits_cc.fetch_add(1, Ordering::Relaxed);
                let body = json!({
                    "gauges": {
                        "requests_running": 1,
                        "requests_waiting": 0,
                        "requests_prefilling": 0,
                        "generation_tokens_live": 5,
                        "prefill_tokens_live": 0
                    },
                    "counters": {
                        "generation_tokens_total": 100,
                        "prefill_tokens_total": 50
                    }
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    // Case A: sampler returns fetched_at == 0.0 initially -> must fall back to HTTP immediately!
    let sampler = Arc::new(WallClockMockSampler {
        data: Mutex::new(HashMap::new()),
    });
    sampler.data.lock().unwrap().insert(
        "S1".to_string(),
        RawProgressCounters {
            fetched_at: 0.0,
            inflight: 1,
            prefilling: 0,
            progress_sum: 155,
        },
    );
    let mono_now = Arc::new(Mutex::new(10.0f64));
    let mono_c = Arc::clone(&mono_now);
    let wd = ProgressWatchdog::new(
        vec![make_spec("S1", port, "studio1")],
        dir.path(),
        BTreeMap::new(),
        WatchdogConfig {
            enabled: true,
            poll_s: 5.0,
            stall_s: 30.0,
            prefill_stall_s: 60.0,
        },
        Some(sampler.clone()),
        None,
        Arc::new(DefaultWatchdogHost),
        None,
    )
    .with_clock(Arc::new(move || *mono_c.lock().unwrap()))
    .with_http_fallback(true);

    let _ = wd.check_once().await;
    assert_eq!(
        http_hits.load(Ordering::Relaxed),
        1,
        "fetched_at == 0.0 must immediately trigger HTTP fallback"
    );

    // Case B: sampler advances once with wall clock, then freezes.
    // Once stale > 3 * poll_s (= 15s), EVERY subsequent poll_s tick must poll HTTP (not every 4 * poll_s).
    let wall_ts = unix_now_s();
    sampler.data.lock().unwrap().insert(
        "S1".to_string(),
        RawProgressCounters {
            fetched_at: wall_ts,
            inflight: 1,
            prefilling: 0,
            progress_sum: 155,
        },
    );
    *mono_now.lock().unwrap() = 20.0;
    let _ = wd.check_once().await;
    assert_eq!(http_hits.load(Ordering::Relaxed), 1);

    // At t = 36.0 (16s > 15s stale threshold): HTTP fallback #1 (total hits = 2)
    *mono_now.lock().unwrap() = 36.0;
    let _ = wd.check_once().await;
    assert_eq!(http_hits.load(Ordering::Relaxed), 2);

    // At t = 41.0 (+5s = poll_s, sampler STILL frozen at wall_ts): HTTP fallback MUST fire again (total hits = 3)!
    *mono_now.lock().unwrap() = 41.0;
    let _ = wd.check_once().await;
    assert_eq!(
        http_hits.load(Ordering::Relaxed),
        3,
        "HTTP fallback must poll on every tick while sampler remains stale, not reset stale timer"
    );

    server_task.abort();
}

// ---------------------------------------------------------------------------
// 16. Extreme finite config durations never panic at runtime
// ---------------------------------------------------------------------------

#[tokio::test]
async fn extreme_finite_duration_config_never_panics_at_runtime() {
    let raw = json!({
        "listen": "127.0.0.1:0",
        "read_timeout_s": 1e30,
        "probe_ttl_s": 1e30,
        "backends": [{"name": "S1", "url": "http://127.0.0.1:11399", "box": "studio1"}],
        "sampler": {"interval_s": 1e30, "history": 10},
        "cluster": {
            "enabled": true,
            "peer_fetch": {"timeout_s": 1e30},
            "mover": {"interval_s": 1e30},
            "watchdog": {"poll_s": 1e30}
        }
    });
    let cfg = mlx_router::config::validate_config_value(&raw).expect("config validates");
    // Constructing & running BackendSampler + WiredCluster + fetch_wait_cap + safe_duration_secs must never panic!
    let _ = mlx_router::cluster::peer_fetch::fetch_wait_cap(cfg.cluster.peer_fetch.timeout_s);
    let _ = mlx_router::util::safe_duration_secs(f64::NAN, 0.1, 10.0);
    let _ = mlx_router::util::safe_duration_secs(f64::INFINITY, 0.1, 10.0);
    let _ = mlx_router::util::safe_duration_secs(-5.0, 0.1, 10.0);

    let specs = vec![make_spec("S1", 11399, "studio1")];
    let router = Router::builder(specs.clone()).build();
    let sampler = mlx_router::sampler::BackendSampler::new(
        specs,
        None,
        cfg.sampler.interval_s,
        cfg.sampler.history,
    );
    let (tx, rx) = watch::channel(false);
    let h = sampler.start(rx.clone());
    let wired = mlx_router::server::WiredCluster::new(&cfg, router, Some(sampler), None)
        .expect("WiredCluster::new must not panic");
    let handles = wired.start_loops(rx);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let _ = tx.send(true);
    h.await.expect("sampler task must not panic");
    for bh in handles {
        bh.await.expect("cluster background task must not panic");
    }

    // Also verify run_server fails cleanly on an already-bound port without leaking or panicking.
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let occupied_port = occupied.local_addr().unwrap().port();
    let mut bad_cfg = cfg;
    bad_cfg.listen = format!("127.0.0.1:{occupied_port}");
    let err = mlx_router::server::run_server(bad_cfg).await;
    assert!(err.is_err(), "bind on occupied port must return Err");
    drop(occupied);
}

// ---------------------------------------------------------------------------
// 17. Dashboard non-GET returns 405 (never proxied) & Slowloris headers time out
// ---------------------------------------------------------------------------

#[tokio::test]
async fn dashboard_non_get_returns_405_and_slowloris_headers_timeout_cleanly() {
    let backend_hits = Arc::new(AtomicUsize::new(0));
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bport = backend.local_addr().unwrap().port();
    let bhits_c = Arc::clone(&backend_hits);
    let btask = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = backend.accept().await else {
                break;
            };
            bhits_c.fetch_add(1, Ordering::Relaxed);
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await;
        }
    });

    let router = Router::builder(vec![make_spec("S1", bport, "studio1")]).build();
    let state = Arc::new(
        ProxyState::new(Arc::clone(&router)).with_read_timeout(Duration::from_millis(250)),
    );
    let (addr, tx, handle) = spawn_test_server(state).await;

    // POST /dashboard/app.js must return 405 Allow: GET and NEVER reach upstream backend!
    let (st, hdrs, _) = http_req(addr, "POST", "/dashboard/app.js", &[], Some(b"x"))
        .await
        .unwrap();
    assert_eq!(st, 405);
    assert_eq!(
        hdrs.get(http::header::ALLOW).and_then(|v| v.to_str().ok()),
        Some("GET")
    );
    assert_eq!(
        backend_hits.load(Ordering::Relaxed),
        0,
        "POST /dashboard/* must never be proxied to upstream backend"
    );

    // Slowloris client: send incomplete HTTP headers and stall -> server must close connection after header timeout!
    let mut slow = TcpStream::connect(addr).await.unwrap();
    slow.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n")
        .await
        .unwrap();
    let mut buf = [0u8; 256];
    let res = tokio::time::timeout(Duration::from_secs(2), slow.read(&mut buf)).await;
    assert!(
        res.is_ok(),
        "Slowloris incomplete headers must time out instead of hanging forever"
    );

    let _ = tx.send(true);
    let _ = handle.await;
    btask.abort();
}
