//! No-redirect HTTP/1.1 frame sink posting changed 24,576-byte RGB888 frames.

use std::sync::Mutex;
use std::time::Duration;

use bytes::Bytes;
use http::{Method, Request};
use http_body_util::{BodyExt, Full, Limited};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use tokio::net::TcpStream;

use crate::display::board::{expand_user, Clock};

struct SinkState {
    last_frame: Option<Vec<u8>>,
    sent: u64,
    last_sent_at: Option<f64>,
    last_ok: Option<bool>,
    last_error: Option<String>,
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
        let parsed =
            url::Url::parse(url).map_err(|_| format!("invalid mirror url: {:?}", url))?;
        let scheme = parsed.scheme().to_string();
        if scheme != "http" && scheme != "https" {
            return Err(format!("invalid mirror url: {:?}", url));
        }
        let host = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| format!("invalid mirror url: {:?}", url))?
            .to_string();
        let port = parsed
            .port_or_known_default()
            .ok_or_else(|| format!("invalid mirror url: {:?}", url))?;

        let addr = if host.contains(':') && !host.starts_with('[') {
            format!("[{}]:{}", host, port)
        } else {
            format!("{}:{}", host, port)
        };
        let host_header = if parsed.port().is_some() {
            addr.clone()
        } else {
            host
        };
        let base_path = parsed.path().trim_end_matches('/');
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
                sent: 0,
                last_sent_at: None,
                last_ok: None,
                last_error: None,
            }),
        })
    }

    fn read_key(&self) -> Result<Option<String>, std::io::Error> {
        let Some(ref kf) = self.key_file else {
            return Ok(None);
        };
        if kf.is_empty() {
            return Ok(None);
        }
        let path = expand_user(kf);
        let raw = std::fs::read_to_string(path)?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            Ok(None)
        } else {
            Ok(Some(trimmed.to_string()))
        }
    }

    /// Clear last sent frame cache so the next push sends unconditionally.
    pub fn reset(&self) {
        let mut st = self.state.lock().expect("sink mutex poisoned");
        st.last_frame = None;
    }

    pub fn status(&self, private: bool, enabled: bool) -> Value {
        let st = self.state.lock().expect("sink mutex poisoned");
        if private {
            json!({
                "enabled": enabled,
                "sent": st.sent,
                "last_sent_at": st.last_sent_at,
                "last_ok": st.last_ok,
                "url": self.url,
                "last_error": st.last_error,
            })
        } else {
            json!({
                "enabled": enabled,
                "sent": st.sent,
                "last_sent_at": st.last_sent_at,
                "last_ok": st.last_ok,
            })
        }
    }

    fn set_error(&self, msg: String) {
        let mut st = self.state.lock().expect("sink mutex poisoned");
        st.last_ok = Some(false);
        st.last_error = Some(msg);
    }

    /// POST `frame_rgb` only if it differs from the last successfully sent frame.
    pub async fn push(&self, frame_rgb: &[u8]) -> bool {
        {
            let st = self.state.lock().expect("sink mutex poisoned");
            if st.last_frame.as_deref() == Some(frame_rgb) {
                return false;
            }
        }

        let key = match self.read_key() {
            Ok(k) => k,
            Err(err) => {
                // Never include key paths or contents in errors/logs.
                self.set_error(format!("key file unreadable: {:?}", err.kind()));
                return false;
            }
        };

        if self.scheme != "http" {
            self.set_error(format!("unsupported scheme: {}", self.scheme));
            return false;
        }

        let body_bytes = Bytes::copy_from_slice(frame_rgb);
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(&self.request_target)
            .header(http::header::HOST, &self.host_header)
            .header(http::header::CONTENT_TYPE, "application/octet-stream")
            .header(http::header::CONTENT_LENGTH, body_bytes.len().to_string());
        if let Some(ref k) = key {
            builder = builder.header("X-Api-Key", k.as_str());
        }
        let req = match builder.body(Full::new(body_bytes)) {
            Ok(r) => r,
            Err(e) => {
                self.set_error(format!("request build error: {}", e));
                return false;
            }
        };

        let send_fut = async {
            let stream = TcpStream::connect(&self.addr).await?;
            let (mut sender, conn) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(std::io::Error::other)?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let resp = sender
                .send_request(req)
                .await
                .map_err(std::io::Error::other)?;
            let status = resp.status();
            let _ = Limited::new(resp.into_body(), 65536).collect().await;
            Ok::<http::StatusCode, std::io::Error>(status)
        };

        let status = match tokio::time::timeout(self.timeout, send_fut).await {
            Ok(Ok(st)) => st,
            Ok(Err(e)) => {
                self.set_error(e.to_string());
                return false;
            }
            Err(_) => {
                self.set_error("request timed out".to_string());
                return false;
            }
        };

        // Never follow 3xx redirects: inspect status directly and record error on non-2xx.
        if !status.is_success() {
            let code = status.as_u16();
            let msg = if (300..400).contains(&code) {
                format!("HTTP {} (redirect blocked)", code)
            } else {
                format!("HTTP {}", code)
            };
            self.set_error(msg);
            return false;
        }

        let now = (self.clock)();
        let mut st = self.state.lock().expect("sink mutex poisoned");
        st.last_frame = Some(frame_rgb.to_vec());
        st.sent += 1;
        st.last_sent_at = Some(now);
        st.last_ok = Some(true);
        st.last_error = None;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::display::board::system_clock;
    use http::{Response, StatusCode};
    use hyper::body::Incoming;
    use hyper::service::service_fn;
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
