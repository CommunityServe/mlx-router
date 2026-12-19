//! No-redirect HTTP/1.1 frame sink posting changed 24,576-byte RGB888 frames.

use std::sync::Mutex;
use std::time::Duration;

use bytes::Bytes;
use http::Method;
use serde_json::{json, Value};

use crate::display::board::Clock;
use crate::util::{read_secret_file, HttpRawErr, HttpRawReq};

/// Result of the most recent delivery attempt.
enum DeliveryOutcome {
    Never,
    Ok,
    Err(String),
}

/// Running total of delivered frames and when the latest one went out.
struct LastSent {
    at: f64,
    count: u64,
}

struct SinkState {
    last_frame: Option<Vec<u8>>,
    last_sent: Option<LastSent>,
    outcome: DeliveryOutcome,
}

/// Posts raw 24,576-byte RGB888 frames to `<url>/frame?fmt=888` on change via hyper HTTP/1.1.
pub struct FrameSink {
    pub url: String,
    scheme: String,
    addr: String,
    host_header: String,
    request_target: String,
    key_file: Option<String>,
    timeout: Duration,
    clock: Clock,
    state: Mutex<SinkState>,
}

impl FrameSink {
    pub fn new(
        url: &str,
        key_file: Option<String>,
        timeout: Duration,
        clock: Clock,
    ) -> Result<Self, String> {
        let parsed = crate::util::parse_http_url(url)
            .map_err(|_| format!("invalid mirror url: {:?}", url))?;
        let scheme = parsed.scheme;
        let host = parsed.host;
        let port = parsed.port;

        let addr = if host.contains(':') && !host.starts_with('[') {
            format!("[{}]:{}", host, port)
        } else {
            format!("{}:{}", host, port)
        };
        let host_header = if parsed.explicit_port.is_some() {
            addr.clone()
        } else {
            host
        };
        let base_path = parsed.path.trim_end_matches('/');
        let request_target = format!("{}/frame?fmt=888", base_path);

        Ok(Self {
            url: url.trim_end_matches('/').to_string(),
            scheme,
            addr,
            host_header,
            request_target,
            key_file,
            timeout,
            clock,
            state: Mutex::new(SinkState {
                last_frame: None,
                last_sent: None,
                outcome: DeliveryOutcome::Never,
            }),
        })
    }

    fn read_key(&self) -> Result<Option<String>, std::io::Error> {
        let path = self.key_file.as_deref().filter(|kf| !kf.is_empty());
        Ok(read_secret_file(path)?.filter(|key| !key.is_empty()))
    }

    /// Clear last sent frame cache so the next push sends unconditionally.
    pub fn reset(&self) {
        self.lock().last_frame = None;
    }

    pub fn status(&self, private: bool, enabled: bool) -> Value {
        let st = self.lock();
        let mut status = json!({
            "enabled": enabled,
            "sent": st.last_sent.as_ref().map_or(0, |s| s.count),
            "last_sent_at": st.last_sent.as_ref().map(|s| s.at),
            "last_ok": match st.outcome {
                DeliveryOutcome::Never => None,
                DeliveryOutcome::Ok => Some(true),
                DeliveryOutcome::Err(_) => Some(false),
            },
        });
        if private {
            status["url"] = json!(self.url);
            status["last_error"] = match &st.outcome {
                DeliveryOutcome::Err(msg) => json!(msg),
                _ => Value::Null,
            };
        }
        status
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, SinkState> {
        self.state.lock().expect("sink mutex poisoned")
    }

    fn fail(&self, msg: String) -> bool {
        self.lock().outcome = DeliveryOutcome::Err(msg);
        false
    }

    /// POST `frame_rgb` only if it differs from the last successfully sent frame.
    pub async fn push(&self, frame_rgb: &[u8]) -> bool {
        if self.lock().last_frame.as_deref() == Some(frame_rgb) {
            return false;
        }

        let key = match self.read_key() {
            Ok(k) => k,
            // Never include key paths or contents in errors/logs.
            Err(err) => return self.fail(format!("key file unreadable: {:?}", err.kind())),
        };

        if self.scheme != "http" {
            return self.fail(format!("unsupported scheme: {}", self.scheme));
        }

        let mut headers = vec![("Content-Type", "application/octet-stream")];
        if let Some(ref k) = key {
            headers.push(("X-Api-Key", k.as_str()));
        }
        let request = HttpRawReq {
            method: Method::POST,
            path: &self.request_target,
            host_hdr: &self.host_header,
            headers: &headers,
            body: Bytes::copy_from_slice(frame_rgb),
            max_body_bytes: 65536,
            timeout: self.timeout,
            connect_timeout: None,
            nodelay: false,
            tls: None,
        };
        // A 3xx is never followed: any non-2xx status is recorded as an error.
        let status = match crate::util::http_raw_request_with(
            &self.addr,
            &request,
            |_| false,
        )
        .await
        {
            Ok(response) => response.status,
            Err(HttpRawErr::Timeout | HttpRawErr::ConnectTimeout) => {
                return self.fail("request timed out".to_string())
            }
            Err(e) => return self.fail(e.to_string()),
        };
        if (300..400).contains(&status) {
            return self.fail(format!("HTTP {status} (redirect blocked)"));
        }
        if !(200..300).contains(&status) {
            return self.fail(format!("HTTP {status}"));
        }

        let now = (self.clock)();
        let mut st = self.lock();
        st.last_frame = Some(frame_rgb.to_vec());
        let count = st.last_sent.as_ref().map_or(0, |s| s.count) + 1;
        st.last_sent = Some(LastSent { at: now, count });
        st.outcome = DeliveryOutcome::Ok;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::display::board::system_clock;
    use http::{Request, Response, StatusCode};
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use std::sync::Arc;
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    #[derive(Clone)]
    struct RecordedReq {
        path: String,
        api_key: Option<String>,
        content_type: Option<String>,
        body: Vec<u8>,
    }

    async fn spawn_stub_relay(
        status: StatusCode,
        location: Option<String>,
    ) -> (String, Arc<Mutex<Vec<RecordedReq>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let records = Arc::new(Mutex::new(Vec::new()));
        let records_cl = Arc::clone(&records);

        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let rec_inner = Arc::clone(&records_cl);
                let loc = location.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let rec_req = Arc::clone(&rec_inner);
                        let loc_req = loc.clone();
                        async move {
                            let path = req
                                .uri()
                                .path_and_query()
                                .map(|pq| pq.as_str().to_string())
                                .unwrap_or_default();
                            let api_key = req
                                .headers()
                                .get("x-api-key")
                                .and_then(|v| v.to_str().ok())
                                .map(|s| s.to_string());
                            let content_type = req
                                .headers()
                                .get("content-type")
                                .and_then(|v| v.to_str().ok())
                                .map(|s| s.to_string());
                            let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
                            rec_req.lock().unwrap().push(RecordedReq {
                                path,
                                api_key,
                                content_type,
                                body,
                            });

                            let mut builder = Response::builder().status(status);
                            if let Some(l) = loc_req {
                                builder = builder.header("Location", l);
                            }
                            let body_text = if status.is_success() { "ok" } else { "err" };
                            Ok::<_, hyper::Error>(builder.body(Full::new(Bytes::from(body_text))).unwrap())
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        (format!("http://{}", addr), records)
    }

    #[tokio::test]
    async fn posts_only_on_change_with_api_key() {
        let td = TempDir::new().unwrap();
        let key_path = td.path().join("relay.key");
        std::fs::write(&key_path, "  super-secret-relay-key-12345  \n").unwrap();

        let (url, records) = spawn_stub_relay(StatusCode::OK, None).await;
        let sink = FrameSink::new(
            &format!("{}/", url),
            Some(key_path.to_string_lossy().into_owned()),
            Duration::from_secs(5),
            system_clock(),
        )
        .unwrap();

        let frame1 = vec![1u8; 128 * 64 * 3];
        let frame2 = vec![2u8; 128 * 64 * 3];

        assert!(
            sink.push(&frame1).await,
            "push failed: {:?}",
            sink.status(true, true)
        );
        let st = sink.status(true, true);
        assert_eq!(st["sent"], 1);
        assert_eq!(st["last_ok"], true);

        // Identical frame is NOT posted again
        assert!(!sink.push(&frame1).await);
        assert_eq!(sink.status(false, true)["sent"], 1);

        // Changed frame IS posted
        assert!(sink.push(&frame2).await);
        assert_eq!(sink.status(false, true)["sent"], 2);

        let recs = records.lock().unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].path, "/frame?fmt=888");
        assert_eq!(recs[0].api_key.as_deref(), Some("super-secret-relay-key-12345"));
        assert_eq!(recs[0].content_type.as_deref(), Some("application/octet-stream"));
        assert_eq!(recs[0].body, frame1);
        assert_eq!(recs[1].body, frame2);
    }

    #[tokio::test]
    async fn never_follows_redirects() {
        let (target_url, target_recs) = spawn_stub_relay(StatusCode::OK, None).await;
        let (redir_url, _redir_recs) = spawn_stub_relay(
            StatusCode::TEMPORARY_REDIRECT,
            Some(format!("{}/frame?fmt=888", target_url)),
        )
        .await;

        let sink = FrameSink::new(&redir_url, None, Duration::from_secs(5), system_clock()).unwrap();
        let frame = vec![9u8; 128 * 64 * 3];
        assert!(!sink.push(&frame).await);

        let st = sink.status(true, true);
        assert_eq!(st["last_ok"], false);
        assert_eq!(st["sent"], 0);
        assert!(
            st["last_error"].as_str().unwrap().contains("307"),
            "unexpected status: {:?}",
            st
        );
        assert_eq!(target_recs.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn missing_key_file_records_error_without_sending() {
        let (url, recs) = spawn_stub_relay(StatusCode::OK, None).await;
        let sink = FrameSink(
            &url,
            Some("/nonexistent/path/secret.key".to_string()),
            Duration::from_secs(5),
            system_clock(),
        );
        let sink = sink.unwrap();
        let frame = vec![7u8; 128 * 64 * 3];
        assert!(!sink.push(&frame).await);
        let st = sink.status(true, true);
        assert_eq!(st["last_ok"], false);
        assert!(st["last_error"].as_str().is_some());
        assert_eq!(recs.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn push_accepts_2xx_with_oversized_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await;
            let hdr = b"HTTP/1.1 200 OK\r\nContent-Length: 70000\r\nConnection: close\r\n\r\n";
            let _ = tokio::io::AsyncWriteExt::write_all(&mut sock, hdr).await;
            let _ = tokio::io::AsyncWriteExt::write_all(&mut sock, &vec![b'x'; 70000]).await;
        });
        let sink = super::FrameSink::new(
            &format!("http://{addr}/frame"),
            None,
            Duration::from_secs(5),
            system_clock(),
        )
        .unwrap();
        let frame = vec![9u8; 128 * 64 * 3];
        assert!(sink.push(&frame).await);
        assert_eq!(sink.status(true, true)["last_ok"], true);
        let _ = srv.await;
    }

    #[allow(non_snake_case)]
    fn FrameSink(
        url: &str,
        key_file: Option<String>,
        timeout: Duration,
        clock: Clock,
    ) -> Result<super::FrameSink, String> {
        super::FrameSink::new(url, key_file, timeout, clock)
    }
}
