//! End-to-end: a real `mlx-router` process must say why a backend is down.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

fn serve(listener: TcpListener, status: &'static str) {
    thread::spawn(move || {
        for sock in listener.incoming().flatten() {
            thread::spawn(move || answer(sock, status));
        }
    });
}

fn answer(mut sock: TcpStream, status: &str) {
    let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
    let mut buf = [0u8; 4096];
    if sock.read(&mut buf).unwrap_or(0) == 0 {
        return;
    }
    let _ = write!(
        sock,
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
    );
}

fn unused_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

struct RouterProc {
    child: Child,
    addr: SocketAddr,
    stderr: Arc<Mutex<Vec<Value>>>,
    _dir: tempfile::TempDir,
}

impl Drop for RouterProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl RouterProc {
    fn start(backends: &[(&str, SocketAddr)]) -> Self {
        Self::start_with_probe_ttl(backends, Duration::from_secs(3))
    }

    fn start_with_probe_ttl(backends: &[(&str, SocketAddr)], probe_ttl: Duration) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let addr = unused_addr();
        let specs: Vec<Value> = backends
            .iter()
            .map(|(name, at)| json!({"name": name, "url": format!("http://{at}"), "box": name}))
            .collect();
        let cfg = dir.path().join("router.json");
        let stats_db = dir.path().join("stats.db");
        std::fs::write(
            &cfg,
            json!({
                "listen": addr.to_string(),
                "backends": specs,
                "probe_ttl_s": probe_ttl.as_secs_f64(),
                "stats": {"db_path": stats_db.to_string_lossy()},
            })
            .to_string(),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_mlx-router"))
            .arg("-c")
            .arg(&cfg)
            .env_remove("MLX_ROUTER_API_KEY")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&stderr);
        let pipe = child.stderr.take().unwrap();
        let router = Self { child, addr, stderr, _dir: dir };
        thread::spawn(move || {
            for line in BufReader::new(pipe).lines().map_while(Result::ok) {
                if let Ok(v) = serde_json::from_str::<Value>(&line) {
                    sink.lock().unwrap().push(v);
                }
            }
        });
        let started = Instant::now();
        while TcpStream::connect(addr).is_err() {
            assert!(started.elapsed() < Duration::from_secs(10), "router never listened");
            thread::sleep(Duration::from_millis(30));
        }
        router
    }

    fn get(&self, path: &str) -> (u16, Value) {
        let mut sock = TcpStream::connect(self.addr).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        write!(sock, "GET {path} HTTP/1.1\r\nHost: router\r\nConnection: close\r\n\r\n").unwrap();
        let mut raw = String::new();
        sock.read_to_string(&mut raw).unwrap();
        let status = raw.split(' ').nth(1).unwrap().parse().unwrap();
        let body = raw.split_once("\r\n\r\n").unwrap().1;
        (status, serde_json::from_str(body).unwrap_or(Value::Null))
    }

    fn events(&self, kind: &str) -> Vec<Value> {
        thread::sleep(Duration::from_millis(200));
        let seen = self.stderr.lock().unwrap();
        seen.iter().filter(|e| e["event"] == kind).cloned().collect()
    }
}

fn bind_again(addr: SocketAddr) -> TcpListener {
    TcpListener::bind(addr).unwrap()
}

#[test]
fn failed_request_dial_reports_its_os_error_and_fails_over() {
    let live = TcpListener::bind("127.0.0.1:0").unwrap();
    let live_addr = live.local_addr().unwrap();
    serve(live, "200 OK");
    let router = RouterProc::start(&[("DEAD", unused_addr()), ("LIVE", live_addr)]);

    assert_eq!(router.get("/v1/models").0, 200);

    let groups = router.get("/router.json").1["groups"].clone();
    let why = groups["DEAD"]["last_error"].as_str().expect("DEAD has a last_error");
    assert!(why.starts_with("connect: ") && why.contains("refused"), "{why}");
    assert_eq!(groups["DEAD"]["failed"], 1);
    assert_eq!(groups["LIVE"]["last_error"], Value::Null);

    let logged = router.events("backend_error");
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0]["backend"], "DEAD");
    assert_eq!(logged[0]["error"], why);
}

#[test]
fn idle_probe_reports_once_and_clears_on_recovery() {
    let addr = unused_addr();
    let probe_ttl = Duration::from_millis(100);
    let router = RouterProc::start_with_probe_ttl(&[("B", addr)], probe_ttl);

    for _ in 0..2 {
        let b = router.get("/stats.json").1["groups"]["B"].clone();
        assert_eq!(b["state"], "down");
        assert!(b["last_error"].as_str().unwrap().contains("refused"), "{b}");
        thread::sleep(probe_ttl * 2);
    }
    assert_eq!(router.events("backend_error").len(), 1);

    serve(bind_again(addr), "200 OK");
    let b = router.get("/stats.json").1["groups"]["B"].clone();
    assert_eq!(b["state"], "serving");
    assert_eq!(b["last_error"], Value::Null);
    let back = router.events("backend_recovered");
    assert_eq!(back.len(), 1, "{back:?}");
    assert_eq!(back[0]["backend"], "B");
}

#[test]
fn unready_backend_reports_its_health_status() {
    let loading = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = loading.local_addr().unwrap();
    serve(loading, "503 Service Unavailable");
    let router = RouterProc::start(&[("B", addr)]);

    let b = router.get("/stats.json").1["groups"]["B"].clone();
    assert_eq!(b["state"], "down");
    assert_eq!(b["last_error"], "health: HTTP 503");

    router.get("/v1/models");
    let b = router.get("/stats.json").1["groups"]["B"].clone();
    assert_eq!(b["last_error"], "health: HTTP 503", "a proxied 503 is no recovery");
}
