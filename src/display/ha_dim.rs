//! Home Assistant WebSocket night-mode dimmer (`render_template` subscription).
//!
//! Tracks either a Home Assistant area (`area:<id>`) or an explicit list of light entity IDs
//! (`light.a,light.b`), with optional sun gating (`sun.sun`) and fallback schedule `Dimmer`.
//!
//! Transport security:
//! - `https://` and `wss://` connect over TLS (`tokio-rustls`) with full certificate verification.
//! - `http://` and `ws://` are permitted without extra config for loopback only.
//! - Non-loopback private/LAN `http://` or `ws://` requires explicit `allow_insecure_http: true`.
//! - Cleartext `http://` / `ws://` to public/globally-routable IP addresses is always refused.
//!
//! Mode evaluation:
//! - Any watched light `'on'` -> day (1.0).
//! - All watched lights known `'off'` (and at least one watched light) -> night (`level`, `floor`).
//! - Otherwise (`unknown`/`unavailable`/empty area) or stale past `stale_s` -> fallback schedule.

use std::collections::hash_map::RandomState;
use std::convert::Infallible;
use std::hash::{BuildHasher, Hasher};
use std::net::{IpAddr, Ipv4Addr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustls::ClientConfig;
use rustls_pki_types::ServerName;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

use crate::display::board::{Clock, Dimmer};
use crate::util::{
    build_tls_config, emit_structured_log, is_loopback_addr, is_loopback_ip, parse_http_url,
    read_secret_file,
};

pub const DEFAULT_STALE_S: f64 = 60.0;
const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_HANDSHAKE_BYTES: usize = 16 * 1024;
const MAX_FRAME_BYTES: usize = 1024 * 1024;

static RNG_COUNTER: AtomicU64 = AtomicU64::new(1);
static MONO_EPOCH: OnceLock<std::time::Instant> = OnceLock::new();

/// Monotonic clock returning seconds since an arbitrary fixed epoch (immune to wall-clock jumps).
pub type MonoClock = Arc<dyn Fn() -> f64 + Send + Sync>;

pub fn system_mono_clock() -> MonoClock {
    let epoch = *MONO_EPOCH.get_or_init(std::time::Instant::now);
    Arc::new(move || epoch.elapsed().as_secs_f64())
}

/// Parsed target for Home Assistant lights watching.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LightsTarget {
    Area(String),
    Entities(Vec<String>),
}

/// Parsed WebSocket endpoint derived from an `http(s)://` or `ws(s)://` Home Assistant URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedWsUrl {
    pub scheme: String,
    pub use_tls: bool,
    pub allow_insecure_http: bool,
    pub host: String,
    pub port: u16,
    pub addr: String,
    pub host_header: String,
    pub path: String,
    pub endpoint: String,
}

/// Parse `area:<id>` or comma-separated entity IDs (`light.a,light.b`).
pub fn parse_lights_spec(spec: &str) -> Result<LightsTarget, String> {
    let raw = spec.trim();
    if raw.is_empty() {
        return Err(
            "Home Assistant lights spec is empty; use area:<id> or light.a,light.b".to_string(),
        );
    }
    if raw
        .as_bytes()
        .get(..5)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"area:"))
    {
        let area_id = raw[5..].trim();
        if !is_valid_area_id(area_id) {
            return Err(format!("invalid Home Assistant area id {area_id:?}"));
        }
        return Ok(LightsTarget::Area(area_id.to_string()));
    }
    let entities: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if entities.is_empty() {
        return Err("Home Assistant lights spec names no entity".to_string());
    }
    for entity in &entities {
        if !is_valid_entity_id(entity) {
            return Err(format!("invalid Home Assistant entity id {entity:?}"));
        }
    }
    Ok(LightsTarget::Entities(entities))
}

/// Validate a Home Assistant area ID (`^[A-Za-z0-9_-]+$`).
pub fn is_valid_area_id(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Validate a Home Assistant entity ID (`^[a-z0-9_]+\.[a-z0-9_]+$`).
pub fn is_valid_entity_id(s: &str) -> bool {
    let Some((domain, object)) = s.split_once('.') else {
        return false;
    };
    if object.contains('.') || domain.is_empty() || object.is_empty() {
        return false;
    }
    let valid_part = |p: &str| {
        p.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    };
    valid_part(domain) && valid_part(object)
}

/// Build the Home Assistant Jinja template tracked over `render_template`.
///
/// Unknown/unavailable lights never collapse into `night`:
/// - any watched light `'on'` -> `day`
/// - watched light count > 0 and every watched light is `'off'` -> `night`
/// - otherwise -> `unknown` (triggers fallback schedule)
pub fn build_template(lights_spec: &str, sun_entity: Option<&str>) -> Result<String, String> {
    let sun = sun_entity.map(str::trim).filter(|s| !s.is_empty());
    if let Some(sun_id) = sun {
        if !is_valid_entity_id(sun_id) {
            return Err(format!("invalid Home Assistant sun entity id {sun_id:?}"));
        }
    }
    let target = parse_lights_spec(lights_spec)?;
    let ls_setup = match target {
        LightsTarget::Area(area_id) => {
            format!("{{% set ls = area_entities('{area_id}') | select('match', '^light\\\\.') | list %}}")
        }
        LightsTarget::Entities(entities) => {
            let quoted = entities
                .iter()
                .map(|e| format!("'{e}'"))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{{% set ls = [{quoted}] %}}")
        }
    };
    let lights_branch = "{% if (ls | select('is_state', 'on') | list | count) > 0 %}day\
                         {% elif (ls | count) > 0 and (ls | select('is_state', 'off') | list | count) == (ls | count) %}night\
                         {% else %}unknown{% endif %}";
    match sun {
        None => Ok(format!("{ls_setup}{lights_branch}")),
        Some(sun_id) => Ok(format!(
            "{{% set sun = states('{sun_id}') %}}\
             {{% if sun == 'above_horizon' %}}day\
             {{% elif sun == 'below_horizon' %}}{ls_setup}{lights_branch}\
             {{% else %}}unknown{{% endif %}}"
        )),
    }
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || is_loopback_addr(host)
}

fn is_private_or_local_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_private_or_local_v4(v4),
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or_else(
            || v6.is_loopback() || v6.is_unique_local() || v6.is_unicast_link_local(),
            is_private_or_local_v4,
        ),
    }
}

fn is_private_or_local_v4(v4: Ipv4Addr) -> bool {
    let o = v4.octets();
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        // RFC 6598 CGNAT / Tailscale (100.64.0.0/10)
        || (o[0] == 100 && (o[1] & 0xc0) == 64)
}

fn strip_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

fn validate_cleartext_peer_ip(ip: IpAddr, allow_insecure_http: bool) -> Result<(), String> {
    if is_loopback_ip(ip) {
        return Ok(());
    }
    if !allow_insecure_http {
        return Err(
            "cleartext ws:// to non-loopback address refused; use https:// or wss:// (or set allow_insecure_http: true for private LAN)"
                .to_string(),
        );
    }
    if !is_private_or_local_ip(ip) {
        return Err(
            "cleartext ws:// to public IP address is not allowed; use https:// or wss://"
                .to_string(),
        );
    }
    Ok(())
}

/// Convert an HA base URL (`http(s)://host:8123` or `ws(s)://host:8123`) into its `/api/websocket` endpoint.
pub fn parse_ws_url(base_url: &str, allow_insecure_http: bool) -> Result<ParsedWsUrl, String> {
    let invalid = || format!("invalid Home Assistant URL {base_url:?}");
    let (scheme_raw, rest) = base_url.trim().split_once("://").ok_or_else(invalid)?;
    let (scheme, http_scheme, use_tls) = match scheme_raw.to_ascii_lowercase().as_str() {
        "http" | "ws" => ("ws".to_string(), "http", false),
        "https" | "wss" => ("wss".to_string(), "https", true),
        _ => return Err(invalid()),
    };
    let parsed = parse_http_url(&format!("{http_scheme}://{rest}")).map_err(|e| {
        if e.starts_with("port must be") {
            e
        } else if e.starts_with("userinfo") {
            format!("userinfo not allowed in Home Assistant URL {base_url:?}")
        } else {
            invalid()
        }
    })?;
    let host = parsed.host.as_str();

    if !use_tls && !is_loopback_host(host) {
        if !allow_insecure_http {
            return Err(
                "cleartext http:// / ws:// to non-loopback host refused; use https:// or wss:// (or set allow_insecure_http: true for private LAN)"
                    .to_string(),
            );
        }
        if let Ok(ip) = strip_brackets(host).parse::<IpAddr>() {
            if !is_private_or_local_ip(ip) {
                return Err(
                    "cleartext http:// / ws:// to public IP is not allowed; use https:// or wss://"
                        .to_string(),
                );
            }
        }
    }

    let port = parsed.port;
    let addr = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let host_header = if parsed.explicit_port.is_some() {
        addr.clone()
    } else {
        host.to_string()
    };
    let base_path = parsed.path.trim_end_matches('/');
    let path = if base_path.ends_with("/api/websocket") {
        base_path.to_string()
    } else {
        format!("{base_path}/api/websocket")
    };
    let endpoint = format!("{scheme}://{host_header}{path}");
    Ok(ParsedWsUrl {
        scheme,
        use_tls,
        allow_insecure_http,
        host: host.to_string(),
        port,
        addr,
        host_header,
        path,
        endpoint,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HaMode {
    Day,
    Night,
}

/// Timing knobs for HA WebSocket connect, write, keepalive, and reconnect backoff.
#[derive(Debug, Clone, Copy)]
pub struct HaDimTiming {
    pub connect_timeout: Duration,
    pub write_timeout: Duration,
    pub ping_interval: Duration,
    pub pong_timeout: Duration,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub auth_fail_backoff: Duration,
}

impl Default for HaDimTiming {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            write_timeout: Duration::from_secs(10),
            ping_interval: Duration::from_secs(30),
            pong_timeout: Duration::from_secs(10),
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            auth_fail_backoff: Duration::from_secs(60),
        }
    }
}

/// What Home Assistant last told us about the lights.
#[derive(Debug, Clone, Copy, PartialEq)]
enum HaReading {
    Unknown,
    Known {
        mode: HaMode,
        /// Monotonic timestamp when we first lost a live subscription while holding `mode`.
        /// Only cleared once a fresh valid `"day"`/`"night"` event arrives on a new subscription.
        stale_since_mono: Option<f64>,
    },
}

#[derive(Debug, Clone, PartialEq)]
enum HaLink {
    Disconnected { last_error: Option<String> },
    Subscribed,
}

struct HaDimState {
    reading: HaReading,
    link: HaLink,
}

/// Where the next keepalive ping is due, or by when its pong must arrive. Exactly one deadline
/// is armed at a time, so a pong timeout can never be pushed back by a later ping.
#[derive(Clone, Copy)]
enum Keepalive {
    Idle { next_ping: Instant },
    AwaitingPong { deadline: Instant },
}

impl Keepalive {
    fn due_at(self) -> Instant {
        match self {
            Self::Idle { next_ping } => next_ping,
            Self::AwaitingPong { deadline } => deadline,
        }
    }
}

/// How the WebSocket reaches Home Assistant.
enum WsTransport {
    Plain { allow_insecure_http: bool },
    Tls(Arc<ClientConfig>),
}

/// Home Assistant WebSocket night-mode dimmer with optional fallback schedule.
pub struct HaDimmer {
    ws_url: ParsedWsUrl,
    token_file: String,
    lights: String,
    sun_entity: Option<String>,
    template: String,
    pub level: f64,
    pub floor: u8,
    pub stale_s: f64,
    fallback: Option<Dimmer>,
    mono_clock: MonoClock,
    timing: HaDimTiming,
    transport: WsTransport,
    state: Mutex<HaDimState>,
}

impl HaDimmer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        url: &str,
        token_file: String,
        lights: &str,
        sun_entity: Option<String>,
        level: f64,
        floor: u8,
        stale_s: f64,
        allow_insecure_http: bool,
        fallback: Option<Dimmer>,
        _clock: Clock,
    ) -> Result<Self, String> {
        Self::with_options(
            url,
            token_file,
            lights,
            sun_entity,
            level,
            floor,
            stale_s,
            allow_insecure_http,
            fallback,
            system_mono_clock(),
            HaDimTiming::default(),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_options(
        url: &str,
        token_file: String,
        lights: &str,
        sun_entity: Option<String>,
        level: f64,
        floor: u8,
        stale_s: f64,
        allow_insecure_http: bool,
        fallback: Option<Dimmer>,
        mono_clock: MonoClock,
        timing: HaDimTiming,
        tls_config_override: Option<Arc<ClientConfig>>,
    ) -> Result<Self, String> {
        let ws_url = parse_ws_url(url, allow_insecure_http)?;
        if token_file.trim().is_empty() {
            return Err("Home Assistant token_file must be non-empty".to_string());
        }
        if !level.is_finite() || level <= 0.0 || level > 1.0 {
            return Err(format!("dim level {level} must be above 0 and at most 1"));
        }
        if !stale_s.is_finite() || stale_s <= 0.0 {
            return Err(format!("ha_dim stale_s {stale_s} must be positive"));
        }
        let lights_trimmed = lights.trim().to_string();
        let sun_trimmed = sun_entity
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let template = build_template(&lights_trimmed, sun_trimmed.as_deref())?;

        let transport = if ws_url.use_tls {
            WsTransport::Tls(match tls_config_override {
                Some(c) => c,
                None => build_tls_config()?,
            })
        } else {
            WsTransport::Plain {
                allow_insecure_http: ws_url.allow_insecure_http,
            }
        };

        Ok(Self {
            ws_url,
            token_file,
            lights: lights_trimmed,
            sun_entity: sun_trimmed,
            template,
            level,
            floor,
            stale_s,
            fallback,
            mono_clock,
            timing,
            transport,
            state: Mutex::new(HaDimState {
                reading: HaReading::Unknown,
                link: HaLink::Disconnected { last_error: None },
            }),
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.ws_url.endpoint
    }

    pub fn template(&self) -> &str {
        &self.template
    }

    fn read_token(&self) -> Result<String, String> {
        let token = read_secret_file(Some(&self.token_file))
            .map_err(|e| format!("token file unreadable: {:?}", e.kind()))?;
        token
            .filter(|t| !t.is_empty())
            .ok_or_else(|| "token file is empty".to_string())
    }

    fn lock(&self) -> MutexGuard<'_, HaDimState> {
        self.state.lock().expect("ha_dim mutex poisoned")
    }

    fn set_mode(&self, raw: &Value) {
        let text = raw.as_str().map(|s| s.trim().to_ascii_lowercase());
        let next = match text.as_deref() {
            Some("day") => Some(HaMode::Day),
            Some("night") => Some(HaMode::Night),
            _ => None,
        };
        let changed = {
            let mut st = self.lock();
            let previous = match st.reading {
                HaReading::Known { mode, .. } => Some(mode),
                HaReading::Unknown => None,
            };
            // A fresh template event clears staleness; an unknown reading has nothing to be stale.
            st.reading = next.map_or(HaReading::Unknown, |mode| HaReading::Known {
                mode,
                stale_since_mono: None,
            });
            previous != next
        };
        if changed {
            let (mode, factor) = match next {
                Some(HaMode::Day) => ("day", 1.0),
                Some(HaMode::Night) => ("night", self.level),
                None => ("unknown", 1.0),
            };
            emit_structured_log(&json!({
                "ts": crate::types::unix_now_s(),
                "event": "ha_dim_mode",
                "mode": mode,
                "factor": factor,
                "floor": self.floor,
            }));
        }
    }

    fn set_error(&self, msg: String) {
        self.lock().link = HaLink::Disconnected {
            last_error: Some(msg),
        };
    }

    fn mark_subscribed(&self) {
        // Note: intentionally do NOT clear `stale_since_mono` here; staleness clears only when
        // a fresh template event arrives, so a silent or broken subscription cannot hold old state.
        self.lock().link = HaLink::Subscribed;
    }

    fn mark_disconnected(&self) {
        let mono_now = (self.mono_clock)();
        let mut st = self.lock();
        if let HaReading::Known {
            stale_since_mono: stale @ None,
            ..
        } = &mut st.reading
        {
            *stale = Some(mono_now);
        }
        if st.link == HaLink::Subscribed {
            st.link = HaLink::Disconnected { last_error: None };
        }
    }

    /// The HA mode still trusted at monotonic `mono_now`; `None` means use the fallback.
    fn live_mode(&self, st: &HaDimState, mono_now: f64) -> Option<HaMode> {
        match st.reading {
            HaReading::Known {
                mode,
                stale_since_mono,
            } if !stale_since_mono.is_some_and(|since| (mono_now - since) > self.stale_s) => {
                Some(mode)
            }
            _ => None,
        }
    }

    fn resolve(&self, mode: Option<HaMode>, now: f64) -> (f64, u8) {
        match (mode, &self.fallback) {
            (Some(HaMode::Night), _) => (self.level, self.floor),
            (None, Some(fallback)) => (fallback.factor(now), fallback.floor),
            _ => (1.0, self.floor),
        }
    }

    /// Compute active `(dim_factor, dim_floor)` at wall-clock timestamp `now`.
    pub fn factor_and_floor(&self, now: f64) -> (f64, u8) {
        let mono_now = (self.mono_clock)();
        let mode = self.live_mode(&self.lock(), mono_now);
        self.resolve(mode, now)
    }

    /// Compute active dim factor at wall-clock timestamp `now`.
    pub fn factor(&self, now: f64) -> f64 {
        self.factor_and_floor(now).0
    }

    /// Status payload for `/display/state.json`. Never leaks `token_file` or token contents.
    pub fn status(&self, now: f64, private: bool) -> Value {
        let mono_now = (self.mono_clock)();
        let (mode, connected, last_error) = {
            let st = self.lock();
            let (connected, last_error) = match &st.link {
                HaLink::Subscribed => (true, None),
                HaLink::Disconnected { last_error } => {
                    (false, private.then(|| last_error.clone()).flatten())
                }
            };
            (self.live_mode(&st, mono_now), connected, last_error)
        };
        let (factor, _) = self.resolve(mode, now);
        let mut status = json!({
            "source": if mode.is_none() { "fallback" } else { "ha" },
            "mode": if factor < 1.0 { "night" } else { "day" },
            "factor": factor,
            "ha_connected": connected,
            "lights": self.lights,
            "sun": self.sun_entity,
        });
        if private {
            status["url"] = json!(self.ws_url.endpoint);
            status["last_error"] = json!(last_error);
        }
        status
    }

    /// Run the reconnecting WebSocket subscriber loop until `shutdown` becomes true.
    pub async fn run(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let mut backoff = self.timing.initial_backoff;

        loop {
            if *shutdown.borrow() {
                break;
            }

            let Err(outcome) = self.run_session(&mut shutdown).await;
            self.mark_disconnected();

            if *shutdown.borrow() {
                break;
            }

            match outcome {
                SessionOutcome::CleanShutdown => break,
                SessionOutcome::AuthError(msg) => {
                    self.set_error(msg.clone());
                    emit_structured_log(&json!({
                        "event": "ha_dim_auth_error",
                        "error": msg,
                        "retry_s": self.timing.auth_fail_backoff.as_secs_f64(),
                    }));
                    if wait_or_shutdown(self.timing.auth_fail_backoff, &mut shutdown).await {
                        break;
                    }
                }
                SessionOutcome::Dropped(msg) => {
                    backoff = self.timing.initial_backoff;
                    if self.retry_after(msg, &mut backoff, &mut shutdown).await {
                        break;
                    }
                }
                SessionOutcome::Handshake(msg) => {
                    if self.retry_after(msg, &mut backoff, &mut shutdown).await {
                        break;
                    }
                }
            }
        }
    }

    /// Record `msg`, wait out `backoff` (then double it); true if shutdown arrived meanwhile.
    async fn retry_after(
        &self,
        msg: String,
        backoff: &mut Duration,
        shutdown: &mut watch::Receiver<bool>,
    ) -> bool {
        self.set_error(msg.clone());
        emit_structured_log(&json!({
            "event": "ha_dim_disconnected",
            "error": msg,
            "retry_s": backoff.as_secs_f64(),
        }));
        if wait_or_shutdown(*backoff, shutdown).await {
            return true;
        }
        *backoff = backoff.saturating_mul(2).min(self.timing.max_backoff);
        false
    }

    /// Apply an `event` frame's template result; other frames are ignored.
    fn apply_event(&self, msg: &Value) {
        if msg_type(msg) != Some("event") {
            return;
        }
        if let Some(result) = msg.get("event").and_then(|e| e.get("result")) {
            self.set_mode(result);
        }
    }

    /// One connect, authenticate, subscribe and event loop; it only ever ends in an outcome.
    async fn run_session(
        &self,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<Infallible, SessionOutcome> {
        let ws = self.run_handshake(shutdown).await?;
        self.run_subscribed(ws, shutdown).await
    }

    /// Connect, authenticate and subscribe; returns the socket once the subscription is confirmed.
    async fn run_handshake(
        &self,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<WsClient, SessionOutcome> {
        let token = self.read_token().map_err(SessionOutcome::AuthError)?;

        let connect_fut = WsClient::connect(&self.ws_url, &self.transport);
        let mut ws = tokio::select! {
            res = tokio::time::timeout(self.timing.connect_timeout, connect_fut) => {
                res.map_err(|_| SessionOutcome::Handshake("connect timed out".to_string()))?
                    .map_err(SessionOutcome::Handshake)?
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    return Err(SessionOutcome::CleanShutdown);
                }
                return Err(SessionOutcome::Handshake("shutdown signal".to_string()));
            }
        };

        // 1. Expect auth_required greeting
        let hello = self.read_json(&mut ws, shutdown).await?;
        if msg_type(&hello) != Some("auth_required") {
            let msg = format!("unexpected HA greeting: {:?}", msg_type(&hello));
            return Err(SessionOutcome::Handshake(msg));
        }

        // 2. Authenticate
        let auth_payload = json!({ "type": "auth", "access_token": token });
        self.send_json(&mut ws, &auth_payload, shutdown).await?;
        let auth_resp = self.read_json(&mut ws, shutdown).await?;
        if msg_type(&auth_resp) != Some("auth_ok") {
            let reason = auth_resp
                .get("message")
                .or_else(|| auth_resp.get("type"))
                .and_then(Value::as_str)
                .unwrap_or("auth_failed");
            return Err(SessionOutcome::AuthError(format!("HA auth failed: {reason}")));
        }

        // 3. Subscribe via render_template and wait for confirmed `result.success == true`
        let sub_payload = json!({
            "id": 1,
            "type": "render_template",
            "template": self.template,
        });
        self.send_json(&mut ws, &sub_payload, shutdown).await?;

        // Wait for the subscription result message (processing any early event that arrives first)
        loop {
            let msg = self.read_json(&mut ws, shutdown).await?;
            if msg_type(&msg) == Some("result") && msg.get("id").and_then(Value::as_u64) == Some(1) {
                if msg.get("success").and_then(Value::as_bool) == Some(true) {
                    return Ok(ws);
                }
                return Err(SessionOutcome::Handshake(subscription_failed(&msg)));
            }
            self.apply_event(&msg);
        }
    }

    /// Event + keepalive loop on a subscribed socket (`ws.next_event()` is strictly cancel-safe).
    async fn run_subscribed(
        &self,
        mut ws: WsClient,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<Infallible, SessionOutcome> {
        self.mark_subscribed();
        emit_structured_log(&json!({
            "event": "ha_dim_connected",
            "url": self.ws_url.endpoint,
            "lights": self.lights,
            "sun": self.sun_entity,
        }));

        let write_timeout = self.timing.write_timeout;
        let mut keepalive = Keepalive::Idle {
            next_ping: Instant::now() + self.timing.ping_interval,
        };

        loop {
            tokio::select! {
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        close_bounded(&mut ws, write_timeout).await;
                        return Err(SessionOutcome::CleanShutdown);
                    }
                }
                _ = tokio::time::sleep_until(keepalive.due_at()) => {
                    match keepalive {
                        Keepalive::AwaitingPong { .. } => {
                            return Err(SessionOutcome::Dropped("keepalive pong timed out".to_string()));
                        }
                        Keepalive::Idle { .. } => {
                            write_frame_bounded(&mut ws, 0x9, b"ping", write_timeout, shutdown, SessionOutcome::Dropped).await?;
                            keepalive = Keepalive::AwaitingPong {
                                deadline: Instant::now() + self.timing.pong_timeout,
                            };
                        }
                    }
                }
                ev = ws.next_event() => {
                    match ev.map_err(SessionOutcome::Dropped)? {
                        WsEvent::Text(text) => {
                            let msg: Value = serde_json::from_str(&text).map_err(|e| {
                                SessionOutcome::Dropped(format!("invalid HA JSON: {e}"))
                            })?;
                            if msg_type(&msg) == Some("result")
                                && msg.get("success").and_then(Value::as_bool) == Some(false)
                            {
                                return Err(SessionOutcome::Dropped(subscription_failed(&msg)));
                            }
                            self.apply_event(&msg);
                        }
                        WsEvent::Ping(payload) => {
                            write_frame_bounded(&mut ws, 0xA, &payload, write_timeout, shutdown, SessionOutcome::Dropped).await?;
                        }
                        WsEvent::Pong => {
                            if matches!(keepalive, Keepalive::AwaitingPong { .. }) {
                                keepalive = Keepalive::Idle {
                                    next_ping: Instant::now() + self.timing.ping_interval,
                                };
                            }
                        }
                        WsEvent::Closed => {
                            close_bounded(&mut ws, write_timeout).await;
                            return Err(SessionOutcome::Dropped("peer closed websocket".to_string()));
                        }
                    }
                }
            }
        }
    }

    async fn send_json(
        &self,
        ws: &mut WsClient,
        payload: &Value,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<(), SessionOutcome> {
        let text = payload.to_string();
        let timeout = self.timing.write_timeout;
        write_frame_bounded(ws, 0x1, text.as_bytes(), timeout, shutdown, SessionOutcome::Handshake).await
    }

    /// The next text message of the handshake, answering pings, within `connect_timeout`.
    async fn read_json(
        &self,
        ws: &mut WsClient,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<Value, SessionOutcome> {
        let write_timeout = self.timing.write_timeout;
        let deadline = Instant::now() + self.timing.connect_timeout;
        loop {
            tokio::select! {
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        close_bounded(ws, write_timeout).await;
                        return Err(SessionOutcome::CleanShutdown);
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(SessionOutcome::Handshake("handshake message timed out".to_string()));
                }
                ev = ws.next_event() => {
                    match ev.map_err(SessionOutcome::Handshake)? {
                        WsEvent::Text(text) => {
                            return serde_json::from_str(&text).map_err(|e| {
                                SessionOutcome::Handshake(format!("invalid HA JSON: {e}"))
                            });
                        }
                        WsEvent::Ping(payload) => {
                            write_frame_bounded(ws, 0xA, &payload, write_timeout, shutdown, SessionOutcome::Handshake).await?;
                        }
                        WsEvent::Pong => continue,
                        WsEvent::Closed => {
                            return Err(SessionOutcome::Handshake("peer closed websocket during handshake".to_string()));
                        }
                    }
                }
            }
        }
    }
}

enum SessionOutcome {
    CleanShutdown,
    AuthError(String),
    /// Lost before the subscription was confirmed.
    Handshake(String),
    /// Lost after the subscription was confirmed.
    Dropped(String),
}

fn subscription_failed(msg: &Value) -> String {
    let error = msg.get("error").unwrap_or(&Value::Null);
    format!("HA template subscription failed: {error}")
}

fn msg_type(msg: &Value) -> Option<&str> {
    msg.get("type").and_then(Value::as_str)
}

async fn close_bounded(ws: &mut WsClient, write_timeout: Duration) {
    let limit = Duration::from_millis(500).min(write_timeout);
    let _ = tokio::time::timeout(limit, ws.write_frame(0x8, &[])).await;
}

async fn wait_or_shutdown(dur: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return true;
    }
    tokio::select! {
        _ = tokio::time::sleep(dur) => false,
        res = shutdown.changed() => res.is_err() || *shutdown.borrow(),
    }
}

async fn write_frame_bounded(
    ws: &mut WsClient,
    opcode: u8,
    payload: &[u8],
    timeout: Duration,
    shutdown: &mut watch::Receiver<bool>,
    disconnect: fn(String) -> SessionOutcome,
) -> Result<(), SessionOutcome> {
    tokio::select! {
        res = shutdown.changed() => {
            if res.is_err() || *shutdown.borrow() {
                return Err(SessionOutcome::CleanShutdown);
            }
            Ok(())
        }
        res = tokio::time::timeout(timeout, ws.write_frame(opcode, payload)) => {
            res.map_err(|_| disconnect("ws write timed out".to_string()))?
                .map_err(disconnect)
        }
    }
}

// ---------------------------------------------------------------------------
// Cancel-safe RFC 6455 WebSocket Client over TcpStream / tokio-rustls TlsStream
// ---------------------------------------------------------------------------

enum WsStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for WsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            WsStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            WsStream::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for WsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            WsStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            WsStream::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            WsStream::Plain(s) => Pin::new(s).poll_flush(cx),
            WsStream::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            WsStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            WsStream::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

enum WsEvent {
    Text(String),
    Ping(Vec<u8>),
    Pong,
    Closed,
}

struct WsClient {
    stream: WsStream,
    /// Unparsed bytes already read from the transport (preserved across `select!` cancellations).
    read_buf: Vec<u8>,
    /// A fragmented message in progress, if any.
    fragment: Option<WsFragment>,
}

enum WsFragment {
    Text(Vec<u8>),
    /// Binary messages are never used, so their payload is not buffered.
    BinaryIgnore,
}

impl WsClient {
    async fn connect(
        url: &ParsedWsUrl,
        transport: &WsTransport,
    ) -> Result<Self, String> {
        let tcp = TcpStream::connect(&url.addr)
            .await
            .map_err(|e| format!("tcp connect failed: {e}"))?;
        let _ = tcp.set_nodelay(true);

        let mut stream = match transport {
            WsTransport::Tls(cfg) => {
                let host_clean = strip_brackets(&url.host).to_string();
                let server_name = ServerName::try_from(host_clean)
                    .map_err(|_| format!("invalid TLS server name {:?}", url.host))?;
                let connector = TlsConnector::from(Arc::clone(cfg));
                let tls_stream = connector
                    .connect(server_name, tcp)
                    .await
                    .map_err(|e| format!("tls handshake failed: {e}"))?;
                WsStream::Tls(Box::new(tls_stream))
            }
            WsTransport::Plain { allow_insecure_http } => {
                let peer = tcp
                    .peer_addr()
                    .map_err(|e| format!("peer_addr failed: {e}"))?;
                validate_cleartext_peer_ip(peer.ip(), *allow_insecure_http)?;
                WsStream::Plain(tcp)
            }
        };

        let nonce = random_bytes_16();
        let ws_key = base64_encode(&nonce);
        let expected_accept = ws_accept_key(&ws_key);

        let req = format!(
            "GET {} HTTP/1.1\r\n\
             Host: {}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: {}\r\n\
             Sec-WebSocket-Version: 13\r\n\r\n",
            url.path, url.host_header, ws_key
        );
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|e| format!("ws handshake write failed: {e}"))?;
        stream
            .flush()
            .await
            .map_err(|e| format!("ws handshake flush failed: {e}"))?;

        let mut buf = Vec::with_capacity(1024);
        let mut chunk = [0u8; 1024];
        let header_end = loop {
            if let Some(pos) = find_crlf_crlf(&buf) {
                break pos;
            }
            if buf.len() >= MAX_HANDSHAKE_BYTES {
                return Err("ws handshake response headers too large".to_string());
            }
            let n = stream
                .read(&mut chunk)
                .await
                .map_err(|e| format!("ws handshake read failed: {e}"))?;
            if n == 0 {
                return Err("eof during ws handshake".to_string());
            }
            buf.extend_from_slice(&chunk[..n]);
        };

        let header_text = std::str::from_utf8(&buf[..header_end])
            .map_err(|_| "non-utf8 ws handshake response".to_string())?;
        let mut lines = header_text.split("\r\n");
        let status_line = lines.next().unwrap_or("");
        let status_code = status_line.split_whitespace().nth(1).unwrap_or("");
        if status_code != "101" {
            return Err(format!("ws upgrade rejected: {status_line:?}"));
        }

        let header = |name: &'static str| {
            lines
                .clone()
                .filter_map(|line| line.split_once(':'))
                .filter(move |(k, _)| k.trim().eq_ignore_ascii_case(name))
                .map(|(_, v)| v.trim())
        };
        let upgrade_ok = header("upgrade").any(|v| v.eq_ignore_ascii_case("websocket"));
        let conn_ok = header("connection").any(|v| {
            v.split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("upgrade"))
        });
        let accept_ok = header("sec-websocket-accept").any(|v| v == expected_accept);
        if !upgrade_ok || !conn_ok || !accept_ok {
            return Err("invalid ws upgrade response headers".to_string());
        }

        let read_buf = buf.split_off(header_end + 4);

        Ok(Self {
            stream,
            read_buf,
            fragment: None,
        })
    }

    async fn write_frame(&mut self, opcode: u8, payload: &[u8]) -> Result<(), String> {
        let mut frame = Vec::with_capacity(14 + payload.len());
        frame.push(0x80 | (opcode & 0x0f));
        let len = payload.len();
        if len < 126 {
            frame.push(0x80 | (len as u8));
        } else if len <= u16::MAX as usize {
            frame.push(0x80 | 126);
            frame.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            frame.push(0x80 | 127);
            frame.extend_from_slice(&(len as u64).to_be_bytes());
        }
        let mask = random_mask_4();
        frame.extend_from_slice(&mask);
        for (i, &b) in payload.iter().enumerate() {
            frame.push(b ^ mask[i & 3]);
        }
        self.stream
            .write_all(&frame)
            .await
            .map_err(|e| format!("ws write failed: {e}"))?;
        self.stream
            .flush()
            .await
            .map_err(|e| format!("ws flush failed: {e}"))
    }

    /// Synchronously decode one complete frame from `self.read_buf`, leaving `self.read_buf`
    /// completely untouched if fewer bytes than a full frame are currently buffered.
    fn try_decode_one_frame(&mut self) -> Result<Option<(bool, u8, Vec<u8>)>, String> {
        let Some(&[b0, b1]) = self.read_buf.first_chunk::<2>() else {
            return Ok(None);
        };
        let fin = (b0 & 0x80) != 0;
        if b0 & 0x70 != 0 {
            return Err("ws non-zero reserved bits".to_string());
        }
        let opcode = b0 & 0x0f;
        let masked = (b1 & 0x80) != 0;
        let len_code = b1 & 0x7f;

        let ext_len = match len_code {
            126 => 2,
            127 => 8,
            _ => 0,
        };
        let mut offset = 2 + ext_len;
        let Some(ext) = self.read_buf.get(2..offset) else {
            return Ok(None);
        };
        let declared = if ext_len == 0 {
            u64::from(len_code)
        } else {
            ext.iter().fold(0, |n, &b| (n << 8) | u64::from(b))
        };
        let payload_len = usize::try_from(declared).unwrap_or(usize::MAX);

        if opcode >= 0x8 && (!fin || payload_len > 125) {
            return Err("invalid ws control frame".to_string());
        }
        if payload_len > MAX_FRAME_BYTES {
            return Err("ws frame exceeds max size".to_string());
        }

        let mask_len = if masked { 4 } else { 0 };
        let total_len = offset + mask_len + payload_len;
        if self.read_buf.len() < total_len {
            return Ok(None);
        }

        let mut mask = [0u8; 4];
        if masked {
            mask.copy_from_slice(&self.read_buf[offset..offset + 4]);
            offset += 4;
        }
        let mut payload = self.read_buf[offset..offset + payload_len].to_vec();
        for (i, b) in payload.iter_mut().enumerate() {
            *b ^= mask[i & 3];
        }
        self.read_buf.drain(..total_len);
        Ok(Some((fin, opcode, payload)))
    }

    /// Strictly cancel-safe event reader: all partial frame bytes and fragment buffers live on
    /// `self`, and no writes occur inside this future.
    async fn next_event(&mut self) -> Result<WsEvent, String> {
        let mut tmp = [0u8; 4096];
        loop {
            while let Some((fin, opcode, payload)) = self.try_decode_one_frame()? {
                match opcode {
                    0x8 => return Ok(WsEvent::Closed),
                    0x9 => return Ok(WsEvent::Ping(payload)),
                    0xA => return Ok(WsEvent::Pong),
                    0x1 | 0x2 => {
                        if self.fragment.is_some() {
                            return Err("unexpected new data frame mid-fragment".to_string());
                        }
                        if !fin {
                            self.fragment = Some(if opcode == 0x1 {
                                WsFragment::Text(payload)
                            } else {
                                WsFragment::BinaryIgnore
                            });
                        } else if opcode == 0x1 {
                            return text_event(payload);
                        }
                        // Ignore unexpected binary frames.
                    }
                    0x0 => {
                        match self.fragment.as_mut() {
                            None => return Err("unexpected ws continuation frame".to_string()),
                            Some(WsFragment::Text(so_far)) => {
                                if so_far.len() + payload.len() > MAX_FRAME_BYTES {
                                    return Err("ws fragmented message exceeds max size".to_string());
                                }
                                so_far.extend_from_slice(&payload);
                            }
                            Some(WsFragment::BinaryIgnore) => {}
                        }
                        if fin {
                            if let Some(WsFragment::Text(completed)) = self.fragment.take() {
                                return text_event(completed);
                            }
                        }
                    }
                    _ => return Err(format!("unsupported ws opcode: {opcode}")),
                }
            }

            if self.read_buf.len() > MAX_FRAME_BYTES + 64 {
                return Err("ws read buffer exceeds max size".to_string());
            }
            let n = self
                .stream
                .read(&mut tmp)
                .await
                .map_err(|e| format!("ws read failed: {e}"))?;
            if n == 0 {
                return Err("ws unexpected eof".to_string());
            }
            self.read_buf.extend_from_slice(&tmp[..n]);
        }
    }
}

fn text_event(payload: Vec<u8>) -> Result<WsEvent, String> {
    String::from_utf8(payload)
        .map(WsEvent::Text)
        .map_err(|_| "invalid utf-8 in ws text frame".to_string())
}

fn find_crlf_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn random_bytes_16() -> [u8; 16] {
    let mut h = Sha256::new();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = RNG_COUNTER.fetch_add(1, Ordering::Relaxed);
    let r1 = RandomState::new().build_hasher().finish();
    let r2 = RandomState::new().build_hasher().finish();
    h.update(nanos.to_le_bytes());
    h.update(std::process::id().to_le_bytes());
    h.update(seq.to_le_bytes());
    h.update(r1.to_le_bytes());
    h.update(r2.to_le_bytes());
    let digest = h.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

fn random_mask_4() -> [u8; 4] {
    let b = random_bytes_16();
    [b[0], b[1], b[2], b[3]]
}

/// Compute `Sec-WebSocket-Accept = base64(SHA-1(key + WS_GUID))` per RFC 6455 §1.3.
fn ws_accept_key(sec_ws_key: &str) -> String {
    let mut input = Vec::with_capacity(sec_ws_key.len() + WS_GUID.len());
    input.extend_from_slice(sec_ws_key.as_bytes());
    input.extend_from_slice(WS_GUID.as_bytes());
    base64_encode(&sha1_digest(&input))
}

/// FIPS 180-4 SHA-1 (used solely for RFC 6455 `Sec-WebSocket-Accept` verification).
fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x67452301;
    let mut h1: u32 = 0xEFCDAB89;
    let mut h2: u32 = 0x98BADCFE;
    let mut h3: u32 = 0x10325476;
    let mut h4: u32 = 0xC3D2E1F0;

    let bit_len = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 80];
    for chunk in msg.as_chunks::<64>().0 {
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*word);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }

    let mut out = [0u8; 20];
    out[0..4].copy_from_slice(&h0.to_be_bytes());
    out[4..8].copy_from_slice(&h1.to_be_bytes());
    out[8..12].copy_from_slice(&h2.to_be_bytes());
    out[12..16].copy_from_slice(&h3.to_be_bytes());
    out[16..20].copy_from_slice(&h4.to_be_bytes());
    out
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::display::board::NIGHT_FLOOR;
    use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio_rustls::TlsAcceptor;

    struct FakeClock(Arc<Mutex<f64>>);

    impl FakeClock {
        fn new(now: f64) -> (Self, Clock) {
            let cell = Arc::new(Mutex::new(now));
            let cl = Arc::clone(&cell);
            let clk: Clock = Arc::new(move || *cl.lock().unwrap());
            (Self(cell), clk)
        }

        fn advance(&self, secs: f64) {
            *self.0.lock().unwrap() += secs;
        }
    }

    async fn server_ws_handshake<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S) -> String {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        let end = loop {
            if let Some(pos) = find_crlf_crlf(&buf) {
                break pos;
            }
            let n = stream.read(&mut tmp).await.unwrap();
            assert!(n > 0);
            buf.extend_from_slice(&tmp[..n]);
        };
        let req = std::str::from_utf8(&buf[..end]).unwrap();
        let mut key = String::new();
        for line in req.split("\r\n") {
            if let Some((k, v)) = line.split_once(':') {
                if k.trim().eq_ignore_ascii_case("sec-websocket-key") {
                    key = v.trim().to_string();
                }
            }
        }
        let accept = ws_accept_key(&key);
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        stream.write_all(resp.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        req.to_string()
    }

    async fn server_send_frame<S: AsyncWrite + Unpin>(
        stream: &mut S,
        fin: bool,
        opcode: u8,
        payload: &[u8],
    ) {
        let mut frame = Vec::new();
        frame.push((if fin { 0x80 } else { 0x00 }) | (opcode & 0x0f));
        if payload.len() < 126 {
            frame.push(payload.len() as u8);
        } else {
            frame.push(126);
            frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        }
        frame.extend_from_slice(payload);
        stream.write_all(&frame).await.unwrap();
        stream.flush().await.unwrap();
    }

    async fn server_read_client_frame<S: AsyncRead + Unpin>(stream: &mut S) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 2];
        stream.read_exact(&mut hdr).await.unwrap();
        let opcode = hdr[0] & 0x0f;
        let masked = (hdr[1] & 0x80) != 0;
        assert!(masked, "client frames must be masked per RFC 6455");
        let len_code = hdr[1] & 0x7f;
        let len = if len_code < 126 {
            len_code as usize
        } else {
            let mut ext = [0u8; 2];
            stream.read_exact(&mut ext).await.unwrap();
            u16::from_be_bytes(ext) as usize
        };
        let mut mask = [0u8; 4];
        stream.read_exact(&mut mask).await.unwrap();
        let mut payload = vec![0u8; len];
        if len > 0 {
            stream.read_exact(&mut payload).await.unwrap();
            for (i, b) in payload.iter_mut().enumerate() {
                *b ^= mask[i & 3];
            }
        }
        (opcode, payload)
    }

    #[test]
    fn rfc6455_accept_vector() {
        assert_eq!(
            ws_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[test]
    fn template_requires_known_off_states_and_handles_unicode_safely() {
        let t_area = build_template("area:office", None).unwrap();
        assert!(t_area.contains("area_entities('office')"));
        assert!(t_area.contains("select('is_state', 'on')"));
        assert!(t_area.contains("select('is_state', 'off')"));
        assert!(t_area.contains("unknown"));

        let t_ent = build_template("light.desk, light.ceiling", None).unwrap();
        assert!(t_ent.contains("['light.desk', 'light.ceiling']"));
        assert!(t_ent.contains("select('is_state', 'off')"));
        assert!(t_ent.contains("unknown"));

        let t_sun = build_template("area:office", Some("sun.sun")).unwrap();
        assert!(t_sun.contains("states('sun.sun')"));
        assert!(t_sun.contains("select('is_state', 'off')"));
        assert!(t_sun.contains("unknown"));

        // Multibyte UTF-8 at byte boundary 5 must never panic (e.g. "abcdé")
        assert!(parse_lights_spec("abcdé").is_err());
        assert!(parse_lights_spec("área:office").is_err());
        assert!(build_template("", None).is_err());
        assert!(build_template("area:bad area", None).is_err());
        assert!(build_template("light.BadCase", None).is_err());
        assert!(build_template("area:office", Some("invalid_sun")).is_err());
    }

    #[test]
    fn ws_url_parsing_tls_and_cleartext_guards() {
        let tls = parse_ws_url("https://ha.example.com:8123", false).unwrap();
        assert!(tls.use_tls);
        assert_eq!(tls.endpoint, "wss://ha.example.com:8123/api/websocket");

        let tls_default_port = parse_ws_url("wss://ha.example.com", false).unwrap();
        assert!(tls_default_port.use_tls);
        assert_eq!(tls_default_port.port, 443);

        // Loopback cleartext works without opt-in
        let lb = parse_ws_url("http://127.0.0.1:8123", false).unwrap();
        assert!(!lb.use_tls);
        assert_eq!(lb.endpoint, "ws://127.0.0.1:8123/api/websocket");
        assert!(parse_ws_url("ws://localhost:8123/api/websocket", false).is_ok());

        // Non-loopback cleartext requires explicit allow_insecure_http
        assert!(parse_ws_url("http://192.168.86.251:8123", false).is_err());
        let lan = parse_ws_url("http://192.168.86.251:8123", true).unwrap();
        assert!(!lan.use_tls);
        assert_eq!(lan.endpoint, "ws://192.168.86.251:8123/api/websocket");

        // Public IP cleartext is ALWAYS refused even with allow_insecure_http: true
        assert!(parse_ws_url("http://8.8.8.8:8123", true).is_err());
        assert!(parse_ws_url("ws://1.1.1.1:8123", true).is_err());
        assert!(parse_ws_url("http://user@127.0.0.1:8123", false).is_err());
        assert!(parse_ws_url("", false).is_err());
    }

    #[tokio::test]
    async fn tls_wss_end_to_end_connection_and_event() {
        let td = TempDir::new().unwrap();
        let tok_path = td.path().join("ha_token");
        std::fs::write(&tok_path, "tls-secret-token-999\n").unwrap();

        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert_der = CertificateDer::from(certified.cert.der().to_vec());
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            certified.signing_key.serialize_der(),
        ));

        let server_cfg = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], key_der)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_cfg));

        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert_der).unwrap();
        let client_cfg = Arc::new(
            ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(tcp).await.unwrap();
            let req = server_ws_handshake(&mut tls).await;
            assert!(req.starts_with("GET /api/websocket HTTP/1.1"));

            server_send_frame(&mut tls, true, 0x1, br#"{"type":"auth_required"}"#).await;
            let (op, auth_raw) = server_read_client_frame(&mut tls).await;
            assert_eq!(op, 0x1);
            let auth: Value = serde_json::from_slice(&auth_raw).unwrap();
            assert_eq!(auth["access_token"], "tls-secret-token-999");

            server_send_frame(&mut tls, true, 0x1, br#"{"type":"auth_ok"}"#).await;
            let _ = server_read_client_frame(&mut tls).await;
            server_send_frame(&mut tls, true, 0x1, br#"{"id":1,"type":"result","success":true}"#)
                .await;
            server_send_frame(
                &mut tls,
                true,
                0x1,
                br#"{"id":1,"type":"event","event":{"result":"night"}}"#,
            )
            .await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        });

        let (_mono_ctrl, mono_clk) = FakeClock::new(0.0);
        let ha = Arc::new(
            HaDimmer::with_options(
                &format!("https://localhost:{port}"),
                tok_path.to_string_lossy().into_owned(),
                "area:office",
                None,
                0.25,
                NIGHT_FLOOR,
                60.0,
                false,
                None,
                mono_clk,
                HaDimTiming::default(),
                Some(client_cfg),
            )
            .unwrap(),
        );

        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(Arc::clone(&ha).run(rx));

        let mut saw_night = false;
        for _ in 0..50 {
            let st = ha.status(1000.0, true);
            if st["ha_connected"] == true && st["mode"] == "night" && st["source"] == "ha" {
                assert!(st["url"].as_str().unwrap().starts_with("wss://"));
                saw_night = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(saw_night, "expected wss:// TLS HA night mode");

        tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn ping_cancellation_preserves_partial_frames_and_fragment_pong() {
        let td = TempDir::new().unwrap();
        let tok_path = td.path().join("ha_token");
        std::fs::write(&tok_path, "token-cancel-safe\n").unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            server_ws_handshake(&mut s).await;
            server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_required"}"#).await;
            let _ = server_read_client_frame(&mut s).await;
            server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_ok"}"#).await;
            let _ = server_read_client_frame(&mut s).await;
            server_send_frame(&mut s, true, 0x1, br#"{"id":1,"type":"result","success":true}"#)
                .await;

            // Start a fragmented text frame, sending ONLY the first half + first byte of the
            // continuation header so `next_event()` is mid-read when the client's ping timer fires!
            let ev = br#"{"id":1,"type":"event","event":{"result":"night"}}"#;
            server_send_frame(&mut s, false, 0x1, &ev[..18]).await;

            // Wait for client's periodic ping while fragmented message is in flight
            let (ping_op, ping_payload) = server_read_client_frame(&mut s).await;
            assert_eq!(ping_op, 0x9, "expected client keepalive ping");
            // Reply with Pong interleaved inside the fragmented message
            server_send_frame(&mut s, true, 0xA, &ping_payload).await;

            // Send the continuation frame split across two TCP writes with a pause in between
            let rest = &ev[18..];
            let mut cont = vec![0x80u8, rest.len() as u8];
            cont.extend_from_slice(rest);
            s.write_all(&cont[..5]).await.unwrap();
            s.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(60)).await;
            s.write_all(&cont[5..]).await.unwrap();
            s.flush().await.unwrap();

            // Answer one more ping to prove pong inside fragment cleared the pong deadline
            let (ping2_op, ping2_payload) = server_read_client_frame(&mut s).await;
            assert_eq!(ping2_op, 0x9);
            server_send_frame(&mut s, true, 0xA, &ping2_payload).await;
            tokio::time::sleep(Duration::from_millis(80)).await;
        });

        let (_mono_ctrl, mono_clk) = FakeClock::new(0.0);
        let timing = HaDimTiming {
            connect_timeout: Duration::from_secs(2),
            write_timeout: Duration::from_secs(2),
            ping_interval: Duration::from_millis(40),
            pong_timeout: Duration::from_millis(120),
            initial_backoff: Duration::from_secs(10),
            max_backoff: Duration::from_secs(10),
            auth_fail_backoff: Duration::from_secs(10),
        };
        let ha = Arc::new(
            HaDimmer::with_options(
                &format!("http://{addr}"),
                tok_path.to_string_lossy().into_owned(),
                "area:office",
                None,
                0.25,
                NIGHT_FLOOR,
                60.0,
                false,
                None,
                mono_clk,
                timing,
                None,
            )
            .unwrap(),
        );

        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(Arc::clone(&ha).run(rx));

        let mut saw_night = false;
        for _ in 0..50 {
            let st = ha.status(1000.0, false);
            if st["ha_connected"] == true && st["mode"] == "night" && st["source"] == "ha" {
                saw_night = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(
            saw_night,
            "partial frame / interleaved pong must survive ping timer cancellation"
        );

        server.await.unwrap();
        tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn rejected_retries_and_backward_wall_clock_still_expire_to_fallback() {
        let td = TempDir::new().unwrap();
        let tok_path = td.path().join("ha_token");
        std::fs::write(&tok_path, "token-rejected-retry\n").unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Session 1: succeeds and sends "day"
            {
                let (mut s, _) = listener.accept().await.unwrap();
                server_ws_handshake(&mut s).await;
                server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_required"}"#).await;
                let _ = server_read_client_frame(&mut s).await;
                server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_ok"}"#).await;
                let _ = server_read_client_frame(&mut s).await;
                server_send_frame(&mut s, true, 0x1, br#"{"id":1,"type":"result","success":true}"#)
                    .await;
                server_send_frame(
                    &mut s,
                    true,
                    0x1,
                    br#"{"id":1,"type":"event","event":{"result":"day"}}"#,
                )
                .await;
                tokio::time::sleep(Duration::from_millis(60)).await;
            }
            // Sessions 2 & 3: auth succeeds, but render_template is rejected!
            for _ in 0..2 {
                let Ok((mut s, _)) = listener.accept().await else {
                    break;
                };
                server_ws_handshake(&mut s).await;
                server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_required"}"#).await;
                let _ = server_read_client_frame(&mut s).await;
                server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_ok"}"#).await;
                let _ = server_read_client_frame(&mut s).await;
                server_send_frame(
                    &mut s,
                    true,
                    0x1,
                    br#"{"id":1,"type":"result","success":false,"error":{"code":"template_error"}}"#,
                )
                .await;
            }
        });

        let (mono_ctrl, mono_clk) = FakeClock::new(100.0);
        // 2026-01-01 23:00 UTC -> inside 20:00-07:30 UTC fallback window (0.25:42)
        let wall_night = 1767308400.0;
        let fallback = Dimmer::new("20:00-07:30@0.25:42", "UTC").unwrap();
        let timing = HaDimTiming {
            connect_timeout: Duration::from_secs(2),
            write_timeout: Duration::from_secs(2),
            ping_interval: Duration::from_secs(60),
            pong_timeout: Duration::from_secs(5),
            initial_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_millis(40),
            auth_fail_backoff: Duration::from_secs(60),
        };
        let ha = Arc::new(
            HaDimmer::with_options(
                &format!("http://{addr}"),
                tok_path.to_string_lossy().into_owned(),
                "area:office",
                None,
                0.25,
                40,
                60.0,
                false,
                Some(fallback),
                mono_clk,
                timing,
                None,
            )
            .unwrap(),
        );

        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(Arc::clone(&ha).run(rx));

        // Wait for initial "day" from session 1
        let mut saw_day = false;
        for _ in 0..50 {
            let st = ha.status(wall_night, false);
            if st["ha_connected"] == true && st["source"] == "ha" && st["mode"] == "day" {
                saw_day = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(saw_day);

        // Wait for sessions 2 & 3 (rejected subscriptions) to complete
        server.await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;

        // Within stale window (30s < 60s): still holds "day"
        mono_ctrl.advance(30.0);
        assert_eq!(ha.factor(wall_night), 1.0);

        // Past stale window (65s > 60s) EVEN IF wall clock jumped backward 10 minutes!
        mono_ctrl.advance(35.0);
        let wall_backward = wall_night - 600.0; // 22:50 UTC (still in 20:00-07:30 window)
        assert_eq!(ha.factor_and_floor(wall_backward), (0.25, 42));
        let st = ha.status(wall_backward, false);
        assert_eq!(st["source"], "fallback");
        assert_eq!(st["mode"], "night");

        tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn auth_failure_records_error_without_leaking_token() {
        let td = TempDir::new().unwrap();
        let tok_path = td.path().join("ha_token");
        std::fs::write(&tok_path, "super-secret-ha-token\n").unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let _server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            server_ws_handshake(&mut s).await;
            server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_required"}"#).await;
            let _ = server_read_client_frame(&mut s).await;
            server_send_frame(
                &mut s,
                true,
                0x1,
                br#"{"type":"auth_invalid","message":"Invalid access token or password"}"#,
            )
            .await;
        });

        let (_mono_ctrl, mono_clk) = FakeClock::new(0.0);
        let ha = Arc::new(
            HaDimmer::with_options(
                &format!("http://{addr}"),
                tok_path.to_string_lossy().into_owned(),
                "area:office",
                None,
                0.25,
                NIGHT_FLOOR,
                60.0,
                false,
                None,
                mono_clk,
                HaDimTiming::default(),
                None,
            )
            .unwrap(),
        );

        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(Arc::clone(&ha).run(rx));

        let mut saw_err = false;
        for _ in 0..40 {
            let st = ha.status(1000.0, true);
            if let Some(err) = st["last_error"].as_str() {
                assert!(err.contains("Invalid access token"));
                assert!(!err.contains("super-secret-ha-token"));
                saw_err = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(saw_err);

        tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    }
    fn test_dimmer(token_path: &str, url: &str, mono: Clock, timing: HaDimTiming) -> Arc<HaDimmer> {
        Arc::new(
            HaDimmer::with_options(
                url,
                token_path.to_string(),
                "area:office",
                None,
                0.25,
                NIGHT_FLOOR,
                60.0,
                false,
                None,
                mono,
                timing,
                None,
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn unanswered_ping_times_out_even_when_pong_timeout_exceeds_ping_interval() {
        let td = TempDir::new().unwrap();
        let tok_path = td.path().join("ha_token");
        std::fs::write(&tok_path, "token-keepalive\n").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        // Never answers pings; counts the keepalive bytes seen before the client hangs up.
        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            server_ws_handshake(&mut s).await;
            server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_required"}"#).await;
            let _ = server_read_client_frame(&mut s).await;
            server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_ok"}"#).await;
            let _ = server_read_client_frame(&mut s).await;
            server_send_frame(&mut s, true, 0x1, br#"{"id":1,"type":"result","success":true}"#)
                .await;
            let mut seen = 0usize;
            let mut buf = [0u8; 256];
            loop {
                match tokio::time::timeout(Duration::from_secs(2), s.read(&mut buf)).await {
                    Ok(Ok(n)) if n > 0 => seen += n,
                    Ok(_) => return Some(seen),
                    Err(_) => return None,
                }
            }
        });

        let (_mono, mono_clk) = FakeClock::new(0.0);
        let timing = HaDimTiming {
            connect_timeout: Duration::from_secs(2),
            write_timeout: Duration::from_secs(2),
            ping_interval: Duration::from_millis(40),
            pong_timeout: Duration::from_millis(120),
            initial_backoff: Duration::from_secs(10),
            max_backoff: Duration::from_secs(10),
            auth_fail_backoff: Duration::from_secs(10),
        };
        let ha = test_dimmer(&tok_path.to_string_lossy(), &format!("http://{addr}"), mono_clk, timing);
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(Arc::clone(&ha).run(rx));

        // One 4-byte masked ping frame is 2 + 4 + 4 bytes; a second ping would reset the deadline.
        let seen = server.await.unwrap();
        assert_eq!(seen, Some(10), "exactly one ping, then the dead socket is dropped");
        tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn unknown_reading_drops_staleness_and_subscribe_keeps_it() {
        let (mono, mono_clk) = FakeClock::new(100.0);
        let ha = test_dimmer("unused", "http://127.0.0.1:1", mono_clk, HaDimTiming::default());

        ha.set_mode(&json!("night"));
        ha.mark_disconnected();
        assert_eq!(
            ha.lock().reading,
            HaReading::Known { mode: HaMode::Night, stale_since_mono: Some(100.0) }
        );

        // Resubscribing alone must not revive a stale reading.
        ha.mark_subscribed();
        mono.advance(61.0);
        assert_eq!(
            ha.lock().reading,
            HaReading::Known { mode: HaMode::Night, stale_since_mono: Some(100.0) }
        );
        assert_eq!(ha.status(0.0, false)["source"], "fallback");

        // An unknown template result leaves no stale timestamp dangling.
        ha.set_mode(&json!("unknown"));
        assert_eq!(ha.lock().reading, HaReading::Unknown);
        ha.set_mode(&json!("day"));
        assert_eq!(
            ha.lock().reading,
            HaReading::Known { mode: HaMode::Day, stale_since_mono: None }
        );
    }
}
