//! Shared utility helpers (owned by V2-U1).

use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::{self, Write};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderName, HeaderValue, Method, Request};
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde::Serialize;
use tokio::net::TcpStream;

/// Parsed `http://` or `https://` URL using `http::Uri` (avoids pulling `url`/`idna`/`icu_*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedHttpUrl {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub explicit_port: Option<u16>,
    pub path: String,
}

/// Strictly parse an `http://` or `https://` URL with non-empty host and valid port `1..=65535`.
pub fn parse_http_url(raw: &str) -> Result<ParsedHttpUrl, String> {
    if raw.is_empty()
        || raw.trim() != raw
        || raw.bytes().any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return Err(format!("invalid http(s) URL: {raw:?}"));
    }
    let uri: http::Uri = raw
        .parse()
        .map_err(|_| format!("invalid http(s) URL: {raw:?}"))?;
    let Some(scheme_raw) = uri.scheme_str() else {
        return Err(format!("missing scheme in URL: {raw:?}"));
    };
    let scheme = scheme_raw.to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return Err(format!("unsupported scheme {scheme:?} in {raw:?}"));
    }
    let Some(authority) = uri.authority() else {
        return Err(format!("missing host in URL: {raw:?}"));
    };
    if authority.as_str().contains('@') {
        return Err(format!("userinfo not allowed in URL: {raw:?}"));
    }
    let host = authority.host();
    if host.is_empty() || host == "[]" {
        return Err(format!("missing host in URL: {raw:?}"));
    }
    if !host.starts_with('[') && host.contains(':') {
        return Err(format!("invalid port or unbracketed IPv6 in URL: {raw:?}"));
    }
    // Validate any trailing `:port` portion strictly
    let after_host = &authority.as_str()[host.len()..];
    if !after_host.is_empty() {
        let Some(port_str) = after_host.strip_prefix(':') else {
            return Err(format!("invalid authority in URL: {raw:?}"));
        };
        if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("invalid port in URL: {raw:?}"));
        }
        let parsed_port: u16 = port_str
            .parse()
            .map_err(|_| "port must be between 1 and 65535".to_string())?;
        if parsed_port == 0 {
            return Err("port must be between 1 and 65535".to_string());
        }
    }
    let explicit_port = authority.port_u16();
    let port = explicit_port.unwrap_or(if scheme == "https" { 443 } else { 80 });
    Ok(ParsedHttpUrl {
        scheme,
        host: host.to_string(),
        port,
        explicit_port,
        path: uri.path().to_string(),
    })
}

enum Slot<F: Future> {
    Pending(F),
    Ready(F::Output),
    Taken,
}

/// Future returned by [`join_all`].
pub struct JoinAll<F: Future> {
    slots: Vec<Pin<Box<Slot<F>>>>,
}

impl<F: Future> Future for JoinAll<F> {
    type Output = Vec<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut all_done = true;
        for slot in &mut self.slots {
            // SAFETY: each slot is heap-pinned inside `Pin<Box<Slot<F>>>`; we only
            // mutate the enum variant after polling completes or while `F` is never moved.
            unsafe {
                let s = slot.as_mut().get_unchecked_mut();
                if let Slot::Pending(fut) = s {
                    match Pin::new_unchecked(fut).poll(cx) {
                        Poll::Ready(val) => *s = Slot::Ready(val),
                        Poll::Pending => all_done = false,
                    }
                }
            }
        }
        if !all_done {
            return Poll::Pending;
        }
        let mut out = Vec::with_capacity(self.slots.len());
        for slot in &mut self.slots {
            unsafe {
                let s = slot.as_mut().get_unchecked_mut();
                match std::mem::replace(s, Slot::Taken) {
                    Slot::Ready(val) => out.push(val),
                    _ => unreachable!("all slots ready"),
                }
            }
        }
        Poll::Ready(out)
    }
}

/// Poll an iterator of futures concurrently to completion, preserving input order.
pub fn join_all<I>(iter: I) -> JoinAll<I::Item>
where
    I: IntoIterator,
    I::Item: Future,
{
    let slots = iter
        .into_iter()
        .map(|f| Box::pin(Slot::Pending(f)))
        .collect();
    JoinAll { slots }
}

/// Write `event` to stderr as one JSON line. A failed write is ignored: callers hold locks.
pub fn emit_structured_log(event: &serde_json::Value) {
    use std::io::Write;
    if let Ok(line) = serde_json::to_string(event) {
        let _ = writeln!(std::io::stderr(), "{line}");
    }
}

/// `error` and each of its sources, joined by `: `.
pub fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(inner) = source {
        let inner_text = inner.to_string();
        if !text.ends_with(&inner_text) {
            text = format!("{text}: {inner_text}");
        }
        source = inner.source();
    }
    text
}

/// Future returned by [`any_true`].
pub struct AnyTrue<F: Future<Output = bool>> {
    slots: Vec<Option<Pin<Box<F>>>>,
}

impl<F: Future<Output = bool>> Future for AnyTrue<F> {
    type Output = bool;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<bool> {
        let mut remaining = false;
        for slot in &mut self.slots {
            if let Some(fut) = slot.as_mut() {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(true) => return Poll::Ready(true),
                    Poll::Ready(false) => *slot = None,
                    Poll::Pending => remaining = true,
                }
            }
        }
        if remaining {
            Poll::Pending
        } else {
            Poll::Ready(false)
        }
    }
}

/// Poll an iterator of boolean futures concurrently, returning `true` as soon as any returns `true`.
pub fn any_true<I>(iter: I) -> AnyTrue<I::Item>
where
    I: IntoIterator,
    I::Item: Future<Output = bool>,
{
    let slots = iter.into_iter().map(|f| Some(Box::pin(f))).collect();
    AnyTrue { slots }
}

/// Upper bound (1 year) for converting floating-point seconds into `Duration` / `Instant` deadlines.
pub const MAX_SAFE_DURATION_SECS: f64 = 365.0 * 86400.0;

/// Safely convert a floating-point seconds value into a `Duration` clamped to `[min_s, max_s]`,
/// never panicking on `NaN`, `±Inf`, negative, or huge values.
pub fn safe_duration_secs(secs: f64, min_s: f64, max_s: f64) -> Duration {
    let lo = if min_s.is_finite() && min_s >= 0.0 {
        min_s.min(MAX_SAFE_DURATION_SECS)
    } else {
        0.0
    };
    let hi = if max_s.is_finite() && max_s >= lo {
        max_s.min(MAX_SAFE_DURATION_SECS)
    } else {
        MAX_SAFE_DURATION_SECS.max(lo)
    };
    let clamped = if secs.is_finite() {
        secs.clamp(lo, hi)
    } else if secs.is_sign_positive() {
        hi
    } else {
        lo
    };
    Duration::from_secs_f64(clamped)
}

/// Safely compute `tokio::time::Instant::now() + dur`, clamping to `MAX_SAFE_DURATION_SECS`.
pub fn safe_tokio_deadline(dur: Duration) -> tokio::time::Instant {
    let capped = dur.min(Duration::from_secs(365 * 86400));
    tokio::time::Instant::now()
        .checked_add(capped)
        .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(3600))
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Return `true` if `ip` is IPv4 `127.0.0.0/8`, IPv6 `::1`, or IPv4-mapped `::ffff:127.0.0.0/8`.
pub fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map_or_else(|| v6.is_loopback(), |m| m.is_loopback()),
    }
}

/// Return `true` if `addr` is an IPv4 `127.0.0.0/8`, IPv6 `::1`, or IPv4-mapped `::ffff:127.0.0.0/8`
/// address, accepting socket addresses, surrounding brackets, and IPv6 zones.
pub fn is_loopback_addr(addr: &str) -> bool {
    let text = addr.trim();
    if let Ok(socket) = text.parse::<SocketAddr>() {
        return is_loopback_ip(socket.ip());
    }
    let (host, suffix) = text
        .strip_prefix('[')
        .and_then(|s| s.split_once(']'))
        .unwrap_or((text, ""));
    let host = host.split_once('%').map_or(host, |(ip, _)| ip);
    let Ok(ip) = host.parse::<IpAddr>() else {
        return false;
    };
    let valid_suffix = suffix.is_empty()
        || (ip.is_ipv6()
            && suffix.strip_prefix(':').is_some_and(|port| {
                port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<u16>().is_ok()
            }));
    valid_suffix && is_loopback_ip(ip)
}

/// Expand a leading `~` or `~/` using the `HOME` environment variable.
pub fn expand_tilde(path: &str) -> PathBuf {
    if path == "~" {
        if let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty()) {
            return PathBuf::from(home);
        }
    } else if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty()) {
            let mut pb = PathBuf::from(home);
            let rest_trimmed = rest.trim_start_matches('/');
            if !rest_trimmed.is_empty() {
                pb.push(rest_trimmed);
            }
            return pb;
        }
    }
    PathBuf::from(path)
}

/// Expand `~`, read UTF-8 contents of `path`, and return trimmed text (`None` -> `Ok(None)`).
pub fn read_secret_file(path: Option<&str>) -> Result<Option<String>, io::Error> {
    let Some(p) = path else {
        return Ok(None);
    };
    let expanded = expand_tilde(p);
    let contents = fs::read_to_string(expanded)?;
    Ok(Some(contents.trim().to_string()))
}

/// Write `data` to a fresh temp file beside `path` (optional Unix mode, `sync_all`), then run
/// `publish(tmp)` to move it into place; the temp file never outlives an error.
fn publish_via_tmp<T>(
    path: &Path,
    data: &[u8],
    mode: Option<u32>,
    create_dir: bool,
    publish: impl FnOnce(&Path) -> io::Result<T>,
) -> io::Result<T> {
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => {
            if create_dir {
                fs::create_dir_all(p)?;
            }
            p
        }
        _ => Path::new("."),
    };
    let file_stem = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("tmp");
    let pid = std::process::id();

    let (mut file, tmp_path) = loop {
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".{file_stem}.tmp.{pid}.{seq}"));
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        if let Some(m) = mode {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(m);
        }
        match opts.open(&candidate) {
            Ok(f) => break (f, candidate),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    };

    let write_res = (|| -> Result<(), io::Error> {
        file.write_all(data)?;
        file.flush()?;
        #[cfg(unix)]
        if let Some(m) = mode {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(m))?;
        }
        file.sync_all()?;
        Ok(())
    })();
    drop(file);

    let res = write_res.and_then(|()| publish(&tmp_path));
    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res
}

/// Atomically write `data` to `path` via a same-directory temp file, optional Unix mode,
/// `sync_all`, and `rename`, cleaning up the temp file on any error.
pub fn atomic_write_bytes(path: &Path, data: &[u8], mode: Option<u32>) -> Result<(), io::Error> {
    publish_via_tmp(path, data, mode, true, |tmp| fs::rename(tmp, path))
}

/// Same as [`atomic_write_bytes`] but fails closed if the parent directory does not exist.
pub fn atomic_write_bytes_in_existing_dir(
    path: &Path,
    data: &[u8],
    mode: Option<u32>,
) -> Result<(), io::Error> {
    publish_via_tmp(path, data, mode, false, |tmp| fs::rename(tmp, path))
}

/// Atomically serialize `data` as compact UTF-8 JSON and write it to `path`.
pub fn atomic_write_json<T: Serialize>(
    path: &Path,
    data: &T,
    mode: Option<u32>,
) -> Result<(), io::Error> {
    let bytes = serde_json::to_vec(data)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    atomic_write_bytes(path, &bytes, mode)
}

/// Parse a `host:port` or `[ipv6]:port` listen address string.
pub fn parse_listen(listen: &str) -> Result<(String, u16), String> {
    let raw = listen.trim();
    if raw.is_empty() {
        return Err("listen must be a non-empty 'host:port' string".to_string());
    }
    let (host, port_str) = if raw.starts_with('[') {
        let Some(end_bracket) = raw.find("]:") else {
            return Err(format!(
                "invalid listen address {listen:?}: expected '[host]:port'"
            ));
        };
        let host_part = &raw[1..end_bracket];
        if host_part.contains('[') || host_part.contains(']') {
            return Err(format!(
                "invalid listen address {listen:?}: expected '[host]:port'"
            ));
        }
        (host_part, &raw[end_bracket + 2..])
    } else {
        if raw.matches(':').count() != 1 {
            return Err(format!(
                "invalid listen address {listen:?}: expected 'host:port'"
            ));
        }
        let Some((h, p)) = raw.split_once(':') else {
            return Err(format!(
                "invalid listen address {listen:?}: expected 'host:port'"
            ));
        };
        (h, p)
    };

    if host.is_empty() || host.chars().any(char::is_whitespace) || port_str.is_empty() {
        return Err(format!(
            "invalid listen address {listen:?}: expected 'host:port'"
        ));
    }
    if !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid port in listen address {listen:?}"));
    }
    let port: u16 = port_str
        .parse()
        .map_err(|_| format!("invalid port in listen address {listen:?}"))?;
    Ok((host.to_string(), port))
}

/// Round `v` to `dp` decimal places.
pub fn round_dp(v: f64, dp: i32) -> f64 {
    let factor = 10_f64.powi(dp);
    // Adding positive zero normalizes a rounded -0.0 to 0.0.
    (v * factor).round() / factor + 0.0
}

/// Acquire `m`, recovering the inner value if a previous holder panicked.
pub fn lock_unpoisoned<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Canonical GPU memory refusal reason tokens shared across router, feed, mover, and peer_fetch.
pub const MEMORY_REFUSAL_REASONS: &[&str] = &["memory_refused", "no_memory", "import_no_room"];

/// Return `true` if free-form error text describes a GPU memory refusal.
pub fn text_is_memory_refusal(text: &str) -> bool {
    text.contains("does not fit in GPU memory")
        || (text.contains("requires ~") && text.contains("GPU memory but only"))
}

/// Atomically create `path` only if it does not already exist (`Ok(false)` if already present).
pub fn atomic_write_if_absent(path: &Path, data: &[u8]) -> Result<bool, io::Error> {
    if path.exists() {
        return Ok(false);
    }
    publish_via_tmp(path, data, Some(0o644), false, |tmp| {
        let created = match fs::hard_link(tmp, path) {
            Ok(()) => true,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => false,
            Err(e) => return Err(e),
        };
        let _ = fs::remove_file(tmp);
        Ok(created)
    })
}

/// Build a rustls `ClientConfig` combining native OS roots and `webpki-roots`.
pub fn build_tls_config() -> Result<Arc<rustls::ClientConfig>, String> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_native_certs::load_native_certs().certs {
        let _ = roots.add(cert);
    }
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    Ok(Arc::new(
        rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ))
}

/// Parameters for a single HTTP/1.1 request without following redirects.
#[derive(Debug)]
pub struct HttpRawReq<'a> {
    pub method: Method,
    pub path: &'a str,
    pub host_hdr: &'a str,
    pub headers: &'a [(&'a str, &'a str)],
    pub body: Bytes,
    pub max_body_bytes: usize,
    pub timeout: Duration,
    pub connect_timeout: Option<Duration>,
    pub nodelay: bool,
    pub tls: Option<(&'a Arc<rustls::ClientConfig>, &'a str)>,
}

/// Raw HTTP/1.1 response returned by [`http_raw_request`] / [`http_raw_on_io`].
#[derive(Debug, Clone)]
pub struct HttpRawResp {
    pub status: u16,
    pub content_type: Option<HeaderValue>,
    pub body: Bytes,
}

/// Structured failure class from [`http_raw_request`] / [`http_raw_on_io`].
#[derive(Debug, Clone)]
pub enum HttpRawErr {
    ConnectTimeout,
    Connect(String),
    Tls(String),
    Timeout,
    Handshake(String),
    Build(String),
    Send(String),
    Body(String),
}

impl std::fmt::Display for HttpRawErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConnectTimeout => f.write_str("connect timeout"),
            Self::Connect(e) => write!(f, "connect: {e}"),
            Self::Tls(e) => write!(f, "tls: {e}"),
            Self::Timeout => f.write_str("timeout"),
            Self::Handshake(e) => write!(f, "handshake: {e}"),
            Self::Build(e) => write!(f, "build: {e}"),
            Self::Send(e) => write!(f, "send: {e}"),
            Self::Body(e) => write!(f, "body: {e}"),
        }
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Send one HTTP/1.1 request over an already-connected async stream, reading the body only when
/// `read_body(status)` returns `true`.
pub async fn http_raw_on_io_with<IO>(
    stream: IO,
    req: &HttpRawReq<'_>,
    read_body: impl FnOnce(u16) -> bool,
) -> Result<HttpRawResp, HttpRawErr>
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let mut builder = Request::builder()
        .method(req.method.clone())
        .uri(req.path)
        .header(http::header::HOST, req.host_hdr)
        .header(http::header::CONNECTION, "close");
    for (k, v) in req.headers {
        let name =
            HeaderName::from_bytes(k.as_bytes()).map_err(|e| HttpRawErr::Build(e.to_string()))?;
        let val = HeaderValue::from_str(v).map_err(|e| HttpRawErr::Build(e.to_string()))?;
        builder = builder.header(name, val);
    }
    let http_req = builder
        .body(Full::new(req.body.clone()))
        .map_err(|e| HttpRawErr::Build(e.to_string()))?;
    let (mut sender, conn) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| HttpRawErr::Handshake(e.to_string()))?;
    let _conn_guard = AbortOnDrop(tokio::spawn(async move {
        let _ = conn.await;
    }));
    let resp = sender
        .send_request(http_req)
        .await
        .map_err(|e| HttpRawErr::Send(e.to_string()))?;
    let status = resp.status().as_u16();
    let content_type = resp.headers().get(http::header::CONTENT_TYPE).cloned();
    if !read_body(status) {
        return Ok(HttpRawResp {
            status,
            content_type,
            body: Bytes::new(),
        });
    }
    let body = match Limited::new(resp.into_body(), req.max_body_bytes).collect().await {
        Ok(c) => c.to_bytes(),
        Err(e) => return Err(HttpRawErr::Body(e.to_string())),
    };
    Ok(HttpRawResp {
        status,
        content_type,
        body,
    })
}

/// Send one HTTP/1.1 request over an already-connected async stream.
pub async fn http_raw_on_io<IO>(stream: IO, req: &HttpRawReq<'_>) -> Result<HttpRawResp, HttpRawErr>
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    http_raw_on_io_with(stream, req, |_| true).await
}

/// Connect to `addr` (TCP or TLS) and send one HTTP/1.1 request with custom body read policy.
pub async fn http_raw_request_with(
    addr: &str,
    req: &HttpRawReq<'_>,
    read_body: impl FnOnce(u16) -> bool,
) -> Result<HttpRawResp, HttpRawErr> {
    let connect_dur = req.connect_timeout.unwrap_or(req.timeout).min(req.timeout);
    let op = async {
        let stream = match tokio::time::timeout(connect_dur, TcpStream::connect(addr)).await {
            Ok(Ok(s)) => s,
            Ok(Err(e)) if e.kind() == io::ErrorKind::TimedOut => {
                return Err(HttpRawErr::ConnectTimeout);
            }
            Ok(Err(e)) => return Err(HttpRawErr::Connect(e.to_string())),
            Err(_) => return Err(HttpRawErr::ConnectTimeout),
        };
        if req.nodelay {
            let _ = stream.set_nodelay(true);
        }
        if let Some((tls_cfg, host)) = req.tls {
            let connector = tokio_rustls::TlsConnector::from(Arc::clone(tls_cfg));
            let sni = rustls_pki_types::ServerName::try_from(host.to_string())
                .map_err(|_| HttpRawErr::Tls(format!("invalid server name: {host}")))?;
            let tls_stream = connector
                .connect(sni, stream)
                .await
                .map_err(|e| HttpRawErr::Tls(e.to_string()))?;
            http_raw_on_io_with(tls_stream, req, read_body).await
        } else {
            http_raw_on_io_with(stream, req, read_body).await
        }
    };
    tokio::time::timeout(req.timeout, op)
        .await
        .map_err(|_| HttpRawErr::Timeout)?
}

/// Connect to `addr` (TCP or TLS) and send one HTTP/1.1 request with bounded timeout and body size.
pub async fn http_raw_request(addr: &str, req: &HttpRawReq<'_>) -> Result<HttpRawResp, HttpRawErr> {
    http_raw_request_with(addr, req, |_| true).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tempfile::TempDir;

    #[test]
    fn test_is_loopback_addr() {
        for addr in [
            "127.0.0.1",
            "127.0.0.2",
            "127.255.255.254",
            "127.0.0.1:8080",
            "::1",
            "[::1]",
            "[::1]:1234",
            "::1%lo0",
            "[::1%lo0]",
            "[::1%lo0]:1234",
            "::ffff:127.0.0.1",
            "::ffff:127.1.2.3",
            "[::ffff:127.0.0.1]",
            "  127.0.0.1  ",
        ] {
            assert!(is_loopback_addr(addr), "expected loopback for {addr:?}");
        }

        for addr in [
            "",
            "   ",
            "0.0.0.0",
            "10.0.0.1",
            "192.168.1.1",
            "::",
            "fe80::1%en0",
            "::ffff:10.0.0.1",
            "localhost",
            "not-an-ip",
            "[::1",
            "10.0.0.1:8080",
            "[::1]:65536",
            "[::1]:",
            "[::1]:+80",
            "[::1]evil",
            "[127.0.0.1]:8080",
        ] {
            assert!(!is_loopback_addr(addr), "expected non-loopback for {addr:?}");
        }
    }

    #[test]
    fn test_expand_tilde() {
        let home = std::env::var_os("HOME").map(PathBuf::from);
        if let Some(home_dir) = home {
            assert_eq!(expand_tilde("~"), home_dir);
            assert_eq!(expand_tilde("~/"), home_dir);
            assert_eq!(expand_tilde("~/foo/bar"), home_dir.join("foo/bar"));
            assert_eq!(expand_tilde("~//foo"), home_dir.join("foo"));
        }
        assert_eq!(expand_tilde("/abs/path"), PathBuf::from("/abs/path"));
        assert_eq!(expand_tilde("rel/path"), PathBuf::from("rel/path"));
        assert_eq!(expand_tilde("~otheruser/foo"), PathBuf::from("~otheruser/foo"));
    }

    #[test]
    fn test_read_secret_file() {
        assert_eq!(read_secret_file(None).unwrap(), None);

        let tmp = TempDir::new().unwrap();
        let secret_path = tmp.path().join("secret.txt");
        fs::write(&secret_path, "  my-secret-key \n\t").unwrap();
        assert_eq!(
            read_secret_file(Some(secret_path.to_str().unwrap())).unwrap(),
            Some("my-secret-key".to_string())
        );

        let missing = tmp.path().join("missing.txt");
        assert!(read_secret_file(Some(missing.to_str().unwrap())).is_err());

        let invalid_utf8 = tmp.path().join("bad.bin");
        fs::write(&invalid_utf8, [0xff, 0xfe, 0xfd]).unwrap();
        assert!(read_secret_file(Some(invalid_utf8.to_str().unwrap())).is_err());
    }

    #[test]
    fn test_atomic_write_bytes_and_json() {
        let tmp = TempDir::new().unwrap();
        let target = tmp.path().join("nested").join("dir").join("state.json");

        let mut payload = BTreeMap::new();
        payload.insert("pin", "quad");
        payload.insert("mode", "auto");
        atomic_write_json(&target, &payload, Some(0o600)).unwrap();

        let text = fs::read_to_string(&target).unwrap();
        assert_eq!(text, r#"{"mode":"auto","pin":"quad"}"#);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Overwrite with new bytes & mode; ensure no stray temp files remain
        atomic_write_bytes(&target, b"{\"ok\":true}", Some(0o644)).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"{\"ok\":true}");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o644);
        }

        let entries: Vec<_> = fs::read_dir(target.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(entries, vec!["state.json"]);
    }

    #[test]
    fn test_atomic_write_cleans_temp_on_rename_error() {
        let tmp = TempDir::new().unwrap();
        // Target path is an existing directory, so rename must fail and clean up the temp file
        let target_dir = tmp.path().join("existing_dir");
        fs::create_dir(&target_dir).unwrap();
        assert!(atomic_write_bytes(&target_dir, b"hello", Some(0o600)).is_err());

        let entries: Vec<_> = fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(entries, vec!["existing_dir"]);
    }

    #[test]
    fn test_parse_listen() {
        assert_eq!(
            parse_listen("0.0.0.0:11234").unwrap(),
            ("0.0.0.0".to_string(), 11234)
        );
        assert_eq!(
            parse_listen("127.0.0.1:0").unwrap(),
            ("127.0.0.1".to_string(), 0)
        );
        assert_eq!(
            parse_listen("localhost:8080").unwrap(),
            ("localhost".to_string(), 8080)
        );
        assert_eq!(
            parse_listen("[::1]:11234").unwrap(),
            ("::1".to_string(), 11234)
        );
        assert_eq!(parse_listen("[::]:0").unwrap(), ("::".to_string(), 0));

        for bad in [
            "",
            "   ",
            "127.0.0.1",
            ":11234",
            "127.0.0.1:abc",
            "127.0.0.1:70000",
            "127.0.0.1:-1",
            "127.0.0.1:+80",
            "[::1]",
            "[]:1234",
            "::1:1234",
            "bad host:8080",
        ] {
            assert!(parse_listen(bad).is_err(), "expected error for {bad:?}");
        }
    }

    #[test]
    fn test_parse_http_url_valid_and_invalid() {
        let u = parse_http_url("http://127.0.0.1:11311").unwrap();
        assert_eq!(u.scheme, "http");
        assert_eq!(u.host, "127.0.0.1");
        assert_eq!(u.port, 11311);
        assert_eq!(u.explicit_port, Some(11311));

        let u2 = parse_http_url("HTTPS://[::1]/relay/").unwrap();
        assert_eq!(u2.scheme, "https");
        assert_eq!(u2.host, "[::1]");
        assert_eq!(u2.port, 443);
        assert_eq!(u2.explicit_port, None);
        assert_eq!(u2.path, "/relay/");

        for bad in [
            "",
            " http://127.0.0.1:80",
            "ftp://127.0.0.1:21",
            "http://",
            "http://:8080",
            "http://127.0.0.1:0",
            "http://127.0.0.1:",
            "http://host:notaport",
            "http://host:99999",
            "http://user:pass@127.0.0.1:8080",
            "http://bad host:8080",
        ] {
            assert!(parse_http_url(bad).is_err(), "expected error for {bad:?}");
        }
    }

    #[tokio::test]
    async fn test_join_all_and_any_true() {
        let out = join_all((0..4).map(|i| async move {
            tokio::task::yield_now().await;
            i * 10
        }))
        .await;
        assert_eq!(out, vec![0, 10, 20, 30]);

        assert!(
            any_true([
                Box::pin(async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    false
                }) as Pin<Box<dyn Future<Output = bool> + Send>>,
                Box::pin(async { true }),
            ])
            .await
        );
        assert!(!any_true((0..3).map(|_| async { false })).await);
    }

    #[test]
    fn test_shared_helpers() {
        assert_eq!(round_dp(1.23456, 2), 1.23);
        assert_eq!(round_dp(1.235, 1), 1.2);
        assert_eq!(round_dp(-0.01, 1).to_bits(), 0.0_f64.to_bits());
        assert!(is_loopback_ip("127.0.0.1".parse().unwrap()));
        assert!(is_loopback_ip("::ffff:127.0.0.1".parse().unwrap()));
        assert!(!is_loopback_ip("10.0.0.1".parse().unwrap()));
        assert!(text_is_memory_refusal("model does not fit in GPU memory"));
        assert!(text_is_memory_refusal("requires ~50 GB GPU memory but only 40 GB"));
        assert!(!text_is_memory_refusal("connection reset"));
        assert!(MEMORY_REFUSAL_REASONS.contains(&"memory_refused"));

        let m = Mutex::new(7u32);
        assert_eq!(*lock_unpoisoned(&m), 7);

        let dir = TempDir::new().unwrap();
        let p = dir.path().join("once.txt");
        assert!(atomic_write_if_absent(&p, b"first").unwrap());
        assert!(!atomic_write_if_absent(&p, b"second").unwrap());
        assert_eq!(fs::read(&p).unwrap(), b"first");
    }

    #[tokio::test]
    async fn test_http_raw_request_roundtrip() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 512];
            let _ = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await;
            let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
            let _ = tokio::io::AsyncWriteExt::write_all(&mut sock, resp).await;
        });
        let resp = http_raw_request(
            &addr.to_string(),
            &HttpRawReq {
                method: Method::GET,
                path: "/ping",
                host_hdr: &addr.to_string(),
                headers: &[("X-Test", "1")],
                body: Bytes::new(),
                max_body_bytes: 1024,
                timeout: Duration::from_secs(2),
                connect_timeout: None,
                nodelay: true,
                tls: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(&resp.body[..], b"ok");
        srv.await.unwrap();
    }
}
