//! Home Assistant WebSocket night-mode dimmer (`render_template` subscription).
//!
//! Tracks either a Home Assistant area (`area:<id>`) or an explicit list of light entity IDs
//! (`light.a,light.b`), with optional sun gating (`sun.sun`) and fallback schedule `Dimmer`.
//!
//! Protocol parity with `STRML/pixoticker` `board/ha_dim.py`:
//! - Lights-only (no `sun_entity`): any watched light on -> day (1.0); all off -> night (level, floor).
//! - With `sun_entity`: `above_horizon` -> day; `below_horizon` and 0 lights on -> night; else day.
//! - Unknown state or disconnected longer than `stale_s` (default 60s) -> fallback schedule (or 1.0).

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::display::board::{expand_user, Clock, Dimmer};
use crate::util::emit_structured_log;

pub const DEFAULT_STALE_S: f64 = 60.0;
const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_HANDSHAKE_BYTES: usize = 16 * 1024;
const MAX_FRAME_BYTES: usize = 1024 * 1024;

static RNG_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Parsed target for Home Assistant lights watching.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LightsTarget {
    Area(String),
    Entities(Vec<String>),
}

/// Parsed WebSocket endpoint derived from an `http://` or `ws://` Home Assistant URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedWsUrl {
    pub scheme: String,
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
    if raw.len() >= 5 && raw[..5].eq_ignore_ascii_case("area:") {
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
pub fn build_template(lights_spec: &str, sun_entity: Option<&str>) -> Result<String, String> {
    let sun = sun_entity.map(str::trim).filter(|s| !s.is_empty());
    if let Some(sun_id) = sun {
        if !is_valid_entity_id(sun_id) {
            return Err(format!("invalid Home Assistant sun entity id {sun_id:?}"));
        }
    }
    let target = parse_lights_spec(lights_spec)?;
    let lights_expr = match target {
        LightsTarget::Area(area_id) => {
            if sun.is_none() {
                return Ok(format!(
                    "{{% set ls = area_entities('{area_id}') | select('match', '^light\\\\.') | list %}}\
                     {{% if ls | count == 0 %}}unknown\
                     {{% else %}}{{{{ 'night' if (ls | select('is_state', 'on') | list | count) == 0 else 'day' }}}}\
                     {{% endif %}}"
                ));
            }
            format!(
                "area_entities('{area_id}') | select('match', '^light\\\\.') | select('is_state', 'on') | list | count"
            )
        }
        LightsTarget::Entities(entities) => {
            let quoted = entities
                .iter()
                .map(|e| format!("'{e}'"))
                .collect::<Vec<_>>()
                .join(", ");
            let expr = format!("[{quoted}] | select('is_state', 'on') | list | count");
            if sun.is_none() {
                return Ok(format!("{{{{ 'night' if ({expr}) == 0 else 'day' }}}}"));
            }
            expr
        }
    };
    let sun_id = sun.expect("sun checked above");
    Ok(format!(
        "{{% set sun = states('{sun_id}') %}}\
         {{% if sun == 'above_horizon' %}}day\
         {{% elif sun == 'below_horizon' %}}{{{{ 'night' if ({lights_expr}) == 0 else 'day' }}}}\
         {{% else %}}unknown{{% endif %}}"
    ))
}

/// Convert an HA base URL (`http://host:8123` or `ws://host:8123`) into its `/api/websocket` endpoint.
pub fn parse_ws_url(base_url: &str) -> Result<ParsedWsUrl, String> {
    let raw = base_url.trim();
    if raw.is_empty()
        || raw
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return Err(format!("invalid Home Assistant URL {base_url:?}"));
    }
    let uri: http::Uri = raw
        .parse()
        .map_err(|_| format!("invalid Home Assistant URL {base_url:?}"))?;
    let Some(scheme_raw) = uri.scheme_str() else {
        return Err(format!("invalid Home Assistant URL {base_url:?}"));
    };
    let scheme = match scheme_raw.to_ascii_lowercase().as_str() {
        "http" | "ws" => "ws".to_string(),
        "https" | "wss" => {
            return Err(format!(
                "unsupported Home Assistant URL scheme {scheme_raw:?}: only http:// and ws:// are supported"
            ));
        }
        _ => return Err(format!("invalid Home Assistant URL {base_url:?}")),
    };
    let Some(authority) = uri.authority() else {
        return Err(format!("invalid Home Assistant URL {base_url:?}"));
    };
    if authority.as_str().contains('@') {
        return Err(format!("userinfo not allowed in Home Assistant URL {base_url:?}"));
    }
    let host = authority.host();
    if host.is_empty() || host == "[]" {
        return Err(format!("invalid Home Assistant URL {base_url:?}"));
    }
    if !host.starts_with('[') && host.contains(':') {
        return Err(format!("invalid Home Assistant URL {base_url:?}"));
    }
    let after_host = &authority.as_str()[host.len()..];
    if !after_host.is_empty() {
        let Some(port_str) = after_host.strip_prefix(':') else {
            return Err(format!("invalid Home Assistant URL {base_url:?}"));
        };
        if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("invalid Home Assistant URL {base_url:?}"));
        }
        let parsed_port: u16 = port_str
            .parse()
            .map_err(|_| "port must be between 1 and 65535".to_string())?;
        if parsed_port == 0 {
            return Err("port must be between 1 and 65535".to_string());
        }
    }
    let explicit_port = authority.port_u16();
    let port = explicit_port.unwrap_or(80);
    let addr = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let host_header = if explicit_port.is_some() {
        addr.clone()
    } else {
        host.to_string()
    };
    let base_path = uri.path().trim_end_matches('/');
    let path = if base_path.ends_with("/api/websocket") {
        base_path.to_string()
    } else {
        format!("{base_path}/api/websocket")
    };
    let endpoint = format!("{scheme}://{host_header}{path}");
    Ok(ParsedWsUrl {
        scheme,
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

/// Timing knobs for HA WebSocket connect, keepalive, and reconnect backoff.
#[derive(Debug, Clone, Copy)]
pub struct HaDimTiming {
    pub connect_timeout: Duration,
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
            ping_interval: Duration::from_secs(30),
            pong_timeout: Duration::from_secs(10),
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            auth_fail_backoff: Duration::from_secs(60),
        }
    }
}

struct HaDimState {
    mode: Option<HaMode>,
    connected: bool,
    disconnected_at: Option<f64>,
    last_error: Option<String>,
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
    clock: Clock,
    timing: HaDimTiming,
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
        fallback: Option<Dimmer>,
        clock: Clock,
    ) -> Result<Self, String> {
        Self::with_timing(
            url,
            token_file,
            lights,
            sun_entity,
            level,
            floor,
            stale_s,
            fallback,
            clock,
            HaDimTiming::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_timing(
        url: &str,
        token_file: String,
        lights: &str,
        sun_entity: Option<String>,
        level: f64,
        floor: u8,
        stale_s: f64,
        fallback: Option<Dimmer>,
        clock: Clock,
        timing: HaDimTiming,
    ) -> Result<Self, String> {
        let ws_url = parse_ws_url(url)?;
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
            clock,
            timing,
            state: Mutex::new(HaDimState {
                mode: None,
                connected: false,
                disconnected_at: None,
                last_error: None,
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
        let path = expand_user(&self.token_file);
        let raw = std::fs::read_to_string(path)
            .map_err(|e| format!("token file unreadable: {:?}", e.kind()))?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("token file is empty".to_string());
        }
        Ok(trimmed.to_string())
    }

    fn set_mode(&self, raw: &Value) {
        let parsed_str = raw.as_str().map(|s| s.trim().to_ascii_lowercase());
        let next = match parsed_str.as_deref() {
            Some("day") => Some(HaMode::Day),
            Some("night") => Some(HaMode::Night),
            _ => None,
        };
        let changed = {
            let mut st = self.state.lock().expect("ha_dim mutex poisoned");
            let c = st.mode != next;
            st.mode = next;
            c
        };
        if changed {
            let mode_str = match next {
                Some(HaMode::Day) => "day",
                Some(HaMode::Night) => "night",
                None => "unknown",
            };
            let factor = match next {
                Some(HaMode::Night) => self.level,
                _ => 1.0,
            };
            emit_structured_log(&json!({
                "event": "ha_dim_mode",
                "mode": mode_str,
                "factor": factor,
                "floor": self.floor,
            }));
        }
    }

    fn set_error(&self, msg: String) {
        let mut st = self.state.lock().expect("ha_dim mutex poisoned");
        st.last_error = Some(msg);
    }

    fn mark_connected(&self) {
        let mut st = self.state.lock().expect("ha_dim mutex poisoned");
        st.connected = true;
        st.disconnected_at = None;
        st.last_error = None;
    }

    fn mark_disconnected(&self) {
        let now = (self.clock)();
        let mut st = self.state.lock().expect("ha_dim mutex poisoned");
        if st.connected {
            st.disconnected_at = Some(now);
        }
        st.connected = false;
    }

    /// Compute active `(dim_factor, dim_floor)` at timestamp `now`.
    pub fn factor_and_floor(&self, now: f64) -> (f64, u8) {
        let (mode, connected, disconnected_at) = {
            let st = self.state.lock().expect("ha_dim mutex poisoned");
            (st.mode, st.connected, st.disconnected_at)
        };
        let stale = !connected && disconnected_at.is_some_and(|t| (now - t) > self.stale_s);
        if mode.is_none() || stale {
            return match self.fallback {
                Some(ref fb) => (fb.factor(now), fb.floor),
                None => (1.0, self.floor),
            };
        }
        match mode {
            Some(HaMode::Night) => (self.level, self.floor),
            _ => (1.0, self.floor),
        }
    }

    /// Compute active dim factor at timestamp `now`.
    pub fn factor(&self, now: f64) -> f64 {
        self.factor_and_floor(now).0
    }

    /// Status payload for `/display/state.json`. Never leaks `token_file` or token contents.
    pub fn status(&self, now: f64, private: bool) -> Value {
        let (mode, connected, disconnected_at, last_error) = {
            let st = self.state.lock().expect("ha_dim mutex poisoned");
            (
                st.mode,
                st.connected,
                st.disconnected_at,
                if private { st.last_error.clone() } else { None },
            )
        };
        let stale = !connected && disconnected_at.is_some_and(|t| (now - t) > self.stale_s);
        let using_fallback = mode.is_none() || stale;
        let factor = if using_fallback {
            self.fallback.as_ref().map(|fb| fb.factor(now)).unwrap_or(1.0)
        } else if mode == Some(HaMode::Night) {
            self.level
        } else {
            1.0
        };
        let mode_label = if factor < 1.0 { "night" } else { "day" };
        let source = if using_fallback { "fallback" } else { "ha" };

        if private {
            json!({
                "source": source,
                "mode": mode_label,
                "factor": factor,
                "ha_connected": connected,
                "lights": self.lights,
                "sun": self.sun_entity,
                "url": self.ws_url.endpoint,
                "last_error": last_error,
            })
        } else {
            json!({
                "source": source,
                "mode": mode_label,
                "factor": factor,
                "ha_connected": connected,
                "lights": self.lights,
                "sun": self.sun_entity,
            })
        }
    }

    /// Run the reconnecting WebSocket subscriber loop until `shutdown` becomes true.
    pub async fn run(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let mut backoff = self.timing.initial_backoff;

        loop {
            if *shutdown.borrow() {
                break;
            }

            let session_res = self.run_session(&mut shutdown).await;
            self.mark_disconnected();

            if *shutdown.borrow() {
                break;
            }

            match session_res {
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
                SessionOutcome::Disconnected { msg, was_connected } => {
                    if was_connected {
                        backoff = self.timing.initial_backoff;
                    }
                    self.set_error(msg.clone());
                    emit_structured_log(&json!({
                        "event": "ha_dim_disconnected",
                        "error": msg,
                        "retry_s": backoff.as_secs_f64(),
                    }));
                    if wait_or_shutdown(backoff, &mut shutdown).await {
                        break;
                    }
                    backoff = backoff.saturating_mul(2).min(self.timing.max_backoff);
                }
            }
        }
    }

    async fn run_session(&self, shutdown: &mut watch::Receiver<bool>) -> SessionOutcome {
        let token = match self.read_token() {
            Ok(t) => t,
            Err(err) => return SessionOutcome::AuthError(err),
        };

        let connect_fut = WsClient::connect(&self.ws_url);
        let mut ws = tokio::select! {
            res = tokio::time::timeout(self.timing.connect_timeout, connect_fut) => {
                match res {
                    Ok(Ok(client)) => client,
                    Ok(Err(err)) => return SessionOutcome::Disconnected { msg: err, was_connected: false },
                    Err(_) => return SessionOutcome::Disconnected { msg: "connect timed out".to_string(), was_connected: false },
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    return SessionOutcome::CleanShutdown;
                }
                return SessionOutcome::Disconnected { msg: "shutdown signal".to_string(), was_connected: false };
            }
        };

        // 1. Expect auth_required greeting
        let hello = match read_json_with_timeout(&mut ws, self.timing.connect_timeout, shutdown).await {
            Ok(v) => v,
            Err(outcome) => return outcome,
        };
        if hello.get("type").and_then(|v| v.as_str()) != Some("auth_required") {
            return SessionOutcome::Disconnected {
                msg: format!(
                    "unexpected HA greeting: {:?}",
                    hello.get("type").and_then(|v| v.as_str())
                ),
                was_connected: false,
            };
        }

        // 2. Authenticate
        let auth_payload = json!({ "type": "auth", "access_token": token }).to_string();
        if let Err(err) = ws.send_text(&auth_payload).await {
            return SessionOutcome::Disconnected {
                msg: format!("auth send failed: {err}"),
                was_connected: false,
            };
        }
        let auth_resp =
            match read_json_with_timeout(&mut ws, self.timing.connect_timeout, shutdown).await {
                Ok(v) => v,
                Err(outcome) => return outcome,
            };
        if auth_resp.get("type").and_then(|v| v.as_str()) != Some("auth_ok") {
            let reason = auth_resp
                .get("message")
                .or_else(|| auth_resp.get("type"))
                .and_then(|v| v.as_str())
                .unwrap_or("auth_failed");
            return SessionOutcome::AuthError(format!("HA auth failed: {reason}"));
        }

        // 3. Subscribe via render_template
        let sub_payload = json!({
            "id": 1,
            "type": "render_template",
            "template": self.template,
        })
        .to_string();
        if let Err(err) = ws.send_text(&sub_payload).await {
            return SessionOutcome::Disconnected {
                msg: format!("subscribe send failed: {err}"),
                was_connected: false,
            };
        }

        self.mark_connected();
        emit_structured_log(&json!({
            "event": "ha_dim_connected",
            "url": self.ws_url.endpoint,
            "lights": self.lights,
            "sun": self.sun_entity,
        }));

        // 4. Event + keepalive loop
        let mut next_ping = Instant::now() + self.timing.ping_interval;
        let mut pong_deadline: Option<Instant> = None;

        loop {
            let timer_target = match pong_deadline {
                Some(dl) => dl.min(next_ping),
                None => next_ping,
            };

            tokio::select! {
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        let _ = ws.send_close().await;
                        return SessionOutcome::CleanShutdown;
                    }
                }
                _ = tokio::time::sleep_until(timer_target) => {
                    let now = Instant::now();
                    if let Some(dl) = pong_deadline {
                        if now >= dl {
                            return SessionOutcome::Disconnected {
                                msg: "keepalive pong timed out".to_string(),
                                was_connected: true,
                            };
                        }
                    }
                    if now >= next_ping {
                        if let Err(err) = ws.send_ping(b"ping").await {
                            return SessionOutcome::Disconnected {
                                msg: format!("ping failed: {err}"),
                                was_connected: true,
                            };
                        }
                        pong_deadline = Some(now + self.timing.pong_timeout);
                        next_ping = now + self.timing.ping_interval;
                    }
                }
                ev = ws.next_event() => {
                    match ev {
                        Ok(WsEvent::Text(text)) => {
                            let msg: Value = match serde_json::from_str(&text) {
                                Ok(v) => v,
                                Err(err) => {
                                    return SessionOutcome::Disconnected {
                                        msg: format!("invalid HA JSON: {err}"),
                                        was_connected: true,
                                    };
                                }
                            };
                            match msg.get("type").and_then(|v| v.as_str()) {
                                Some("result") => {
                                    if msg.get("success").and_then(|v| v.as_bool()) == Some(false) {
                                        let err_val = msg.get("error").cloned().unwrap_or(Value::Null);
                                        return SessionOutcome::Disconnected {
                                            msg: format!("HA template subscription failed: {err_val}"),
                                            was_connected: true,
                                        };
                                    }
                                }
                                Some("event") => {
                                    if let Some(result) = msg.get("event").and_then(|e| e.get("result")) {
                                        self.set_mode(result);
                                    }
                                }
                                _ => {}
                            }
                        }
                        Ok(WsEvent::Pong) => {
                            pong_deadline = None;
                        }
                        Ok(WsEvent::Closed) => {
                            return SessionOutcome::Disconnected {
                                msg: "peer closed websocket".to_string(),
                                was_connected: true,
                            };
                        }
                        Err(err) => {
                            return SessionOutcome::Disconnected {
                                msg: err,
                                was_connected: true,
                            };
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
    Disconnected { msg: String, was_connected: bool },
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

async fn read_json_with_timeout(
    ws: &mut WsClient,
    timeout: Duration,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Value, SessionOutcome> {
    let deadline = Instant::now() + timeout;
    loop {
        tokio::select! {
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    let _ = ws.send_close().await;
                    return Err(SessionOutcome::CleanShutdown);
                }
            }
            _ = tokio::time::sleep_until(deadline) => {
                return Err(SessionOutcome::Disconnected {
                    msg: "handshake message timed out".to_string(),
                    was_connected: false,
                });
            }
            ev = ws.next_event() => {
                match ev {
                    Ok(WsEvent::Text(text)) => {
                        return serde_json::from_str(&text).map_err(|err| SessionOutcome::Disconnected {
                            msg: format!("invalid HA JSON: {err}"),
                            was_connected: false,
                        });
                    }
                    Ok(WsEvent::Pong) => continue,
                    Ok(WsEvent::Closed) => {
                        return Err(SessionOutcome::Disconnected {
                            msg: "peer closed websocket during handshake".to_string(),
                            was_connected: false,
                        });
                    }
                    Err(err) => {
                        return Err(SessionOutcome::Disconnected {
                            msg: err,
                            was_connected: false,
                        });
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Minimal RFC 6455 WebSocket Client over tokio::net::TcpStream (zero extra deps)
// ---------------------------------------------------------------------------

enum WsEvent {
    Text(String),
    Pong,
    Closed,
}

struct WsClient {
    stream: TcpStream,
    read_buf: Vec<u8>,
    read_pos: usize,
}

impl WsClient {
    async fn connect(url: &ParsedWsUrl) -> Result<Self, String> {
        let mut stream = TcpStream::connect(&url.addr)
            .await
            .map_err(|e| format!("tcp connect failed: {e}"))?;
        let _ = stream.set_nodelay(true);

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

        let mut upgrade_ok = false;
        let mut conn_ok = false;
        let mut accept_ok = false;
        for line in lines {
            if let Some((name, val)) = line.split_once(':') {
                let k = name.trim().to_ascii_lowercase();
                let v = val.trim();
                match k.as_str() {
                    "upgrade" => {
                        if v.eq_ignore_ascii_case("websocket") {
                            upgrade_ok = true;
                        }
                    }
                    "connection" => {
                        if v.split(',').any(|tok| tok.trim().eq_ignore_ascii_case("upgrade")) {
                            conn_ok = true;
                        }
                    }
                    "sec-websocket-accept" => {
                        if v == expected_accept {
                            accept_ok = true;
                        }
                    }
                    _ => {}
                }
            }
        }
        if !upgrade_ok || !conn_ok || !accept_ok {
            return Err("invalid ws upgrade response headers".to_string());
        }

        let leftover_start = header_end + 4;
        let read_buf = if leftover_start < buf.len() {
            buf[leftover_start..].to_vec()
        } else {
            Vec::new()
        };

        Ok(Self {
            stream,
            read_buf,
            read_pos: 0,
        })
    }

    async fn read_exact_buffered(&mut self, dst: &mut [u8]) -> Result<(), String> {
        let mut filled = 0;
        while filled < dst.len() {
            let avail = self.read_buf.len() - self.read_pos;
            if avail > 0 {
                let take = avail.min(dst.len() - filled);
                dst[filled..filled + take]
                    .copy_from_slice(&self.read_buf[self.read_pos..self.read_pos + take]);
                self.read_pos += take;
                filled += take;
                if self.read_pos == self.read_buf.len() {
                    self.read_buf.clear();
                    self.read_pos = 0;
                }
                continue;
            }
            let n = self
                .stream
                .read(&mut dst[filled..])
                .await
                .map_err(|e| format!("ws read failed: {e}"))?;
            if n == 0 {
                return Err("ws unexpected eof".to_string());
            }
            filled += n;
        }
        Ok(())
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
            .map_err(|e| format!("ws write failed: {e}"))
    }

    async fn send_text(&mut self, text: &str) -> Result<(), String> {
        self.write_frame(0x1, text.as_bytes()).await
    }

    async fn send_ping(&mut self, payload: &[u8]) -> Result<(), String> {
        self.write_frame(0x9, payload).await
    }

    async fn send_pong(&mut self, payload: &[u8]) -> Result<(), String> {
        self.write_frame(0xA, payload).await
    }

    async fn send_close(&mut self) -> Result<(), String> {
        self.write_frame(0x8, &[]).await
    }

    async fn read_one_frame(&mut self) -> Result<(bool, u8, Vec<u8>), String> {
        let mut hdr = [0u8; 2];
        self.read_exact_buffered(&mut hdr).await?;
        let fin = (hdr[0] & 0x80) != 0;
        let rsv = hdr[0] & 0x70;
        if rsv != 0 {
            return Err("ws non-zero reserved bits".to_string());
        }
        let opcode = hdr[0] & 0x0f;
        let masked = (hdr[1] & 0x80) != 0;
        let len_code = hdr[1] & 0x7f;

        let payload_len: usize = if len_code < 126 {
            len_code as usize
        } else if len_code == 126 {
            let mut ext = [0u8; 2];
            self.read_exact_buffered(&mut ext).await?;
            u16::from_be_bytes(ext) as usize
        } else {
            let mut ext = [0u8; 8];
            self.read_exact_buffered(&mut ext).await?;
            let v = u64::from_be_bytes(ext);
            if v > MAX_FRAME_BYTES as u64 {
                return Err("ws frame exceeds max size".to_string());
            }
            v as usize
        };

        if opcode >= 0x8 && (!fin || payload_len > 125) {
            return Err("invalid ws control frame".to_string());
        }
        if payload_len > MAX_FRAME_BYTES {
            return Err("ws frame exceeds max size".to_string());
        }

        let mask = if masked {
            let mut m = [0u8; 4];
            self.read_exact_buffered(&mut m).await?;
            Some(m)
        } else {
            None
        };

        let mut payload = vec![0u8; payload_len];
        if payload_len > 0 {
            self.read_exact_buffered(&mut payload).await?;
            if let Some(m) = mask {
                for (i, b) in payload.iter_mut().enumerate() {
                    *b ^= m[i & 3];
                }
            }
        }
        Ok((fin, opcode, payload))
    }

    async fn next_event(&mut self) -> Result<WsEvent, String> {
        let mut frag_opcode: Option<u8> = None;
        let mut frag_buf: Vec<u8> = Vec::new();

        loop {
            let (fin, opcode, payload) = self.read_one_frame().await?;
            match opcode {
                0x8 => {
                    let _ = self.send_close().await;
                    return Ok(WsEvent::Closed);
                }
                0x9 => {
                    self.send_pong(&payload).await?;
                }
                0xA => {
                    if frag_opcode.is_none() {
                        return Ok(WsEvent::Pong);
                    }
                }
                0x1 | 0x2 => {
                    if frag_opcode.is_some() {
                        return Err("unexpected new data frame mid-fragment".to_string());
                    }
                    if fin {
                        if opcode == 0x1 {
                            let s = String::from_utf8(payload)
                                .map_err(|_| "invalid utf-8 in ws text frame".to_string())?;
                            return Ok(WsEvent::Text(s));
                        }
                        // Ignore unexpected binary frames.
                    } else {
                        frag_opcode = Some(opcode);
                        frag_buf = payload;
                    }
                }
                0x0 => {
                    let Some(orig_op) = frag_opcode else {
                        return Err("unexpected ws continuation frame".to_string());
                    };
                    if frag_buf.len() + payload.len() > MAX_FRAME_BYTES {
                        return Err("ws fragmented message exceeds max size".to_string());
                    }
                    frag_buf.extend_from_slice(&payload);
                    if fin {
                        frag_opcode = None;
                        let completed = std::mem::take(&mut frag_buf);
                        if orig_op == 0x1 {
                            let s = String::from_utf8(completed)
                                .map_err(|_| "invalid utf-8 in ws text frame".to_string())?;
                            return Ok(WsEvent::Text(s));
                        }
                    }
                }
                _ => return Err(format!("unsupported ws opcode: {opcode}")),
            }
        }
    }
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
    for chunk in msg.chunks_exact(64) {
        for (i, word) in chunk.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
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
    use tempfile::TempDir;
    use tokio::net::TcpListener;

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

        fn now(&self) -> f64 {
            *self.0.lock().unwrap()
        }
    }

    async fn server_ws_handshake(stream: &mut TcpStream) -> String {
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
        req.to_string()
    }

    async fn server_send_frame(stream: &mut TcpStream, fin: bool, opcode: u8, payload: &[u8]) {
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
    }

    async fn server_read_client_frame(stream: &mut TcpStream) -> (u8, Vec<u8>) {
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
    fn template_parity_with_pixoticker() {
        let t_area = build_template("area:office", None).unwrap();
        assert_eq!(
            t_area,
            "{% set ls = area_entities('office') | select('match', '^light\\\\.') | list %}\
             {% if ls | count == 0 %}unknown\
             {% else %}{{ 'night' if (ls | select('is_state', 'on') | list | count) == 0 else 'day' }}\
             {% endif %}"
        );

        let t_ent = build_template("light.desk, light.ceiling", None).unwrap();
        assert_eq!(
            t_ent,
            "{{ 'night' if (['light.desk', 'light.ceiling'] | select('is_state', 'on') | list | count) == 0 else 'day' }}"
        );

        let t_sun = build_template("area:office", Some("sun.sun")).unwrap();
        assert_eq!(
            t_sun,
            "{% set sun = states('sun.sun') %}\
             {% if sun == 'above_horizon' %}day\
             {% elif sun == 'below_horizon' %}{{ 'night' if (area_entities('office') | select('match', '^light\\\\.') | select('is_state', 'on') | list | count) == 0 else 'day' }}\
             {% else %}unknown{% endif %}"
        );

        assert!(build_template("", None).is_err());
        assert!(build_template("area:bad area", None).is_err());
        assert!(build_template("light.BadCase", None).is_err());
        assert!(build_template("area:office", Some("invalid_sun")).is_err());
    }

    #[test]
    fn ws_url_parsing_and_scheme_checks() {
        let u = parse_ws_url("http://192.168.86.251:8123").unwrap();
        assert_eq!(u.endpoint, "ws://192.168.86.251:8123/api/websocket");
        assert_eq!(u.addr, "192.168.86.251:8123");
        assert_eq!(u.path, "/api/websocket");

        let u2 = parse_ws_url("ws://ha.local:8123/api/websocket").unwrap();
        assert_eq!(u2.endpoint, "ws://ha.local:8123/api/websocket");

        assert!(parse_ws_url("https://ha.local:8123").is_err());
        assert!(parse_ws_url("wss://ha.local:8123").is_err());
        assert!(parse_ws_url("http://user@ha.local:8123").is_err());
        assert!(parse_ws_url("").is_err());
    }

    #[tokio::test]
    async fn live_day_night_transitions_and_stale_fallback() {
        let td = TempDir::new().unwrap();
        let tok_path = td.path().join("ha_token");
        std::fs::write(&tok_path, "test-ha-token-123456\n").unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let req = server_ws_handshake(&mut s).await;
            assert!(req.starts_with("GET /api/websocket HTTP/1.1"));

            server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_required"}"#).await;
            let (op, auth_raw) = server_read_client_frame(&mut s).await;
            assert_eq!(op, 0x1);
            let auth: Value = serde_json::from_slice(&auth_raw).unwrap();
            assert_eq!(auth["type"], "auth");
            assert_eq!(auth["access_token"], "test-ha-token-123456");

            server_send_frame(&mut s, true, 0x1, br#"{"type":"auth_ok"}"#).await;
            let (op2, sub_raw) = server_read_client_frame(&mut s).await;
            assert_eq!(op2, 0x1);
            let sub: Value = serde_json::from_slice(&sub_raw).unwrap();
            assert_eq!(sub["type"], "render_template");
            assert!(sub["template"].as_str().unwrap().contains("area_entities('office')"));

            server_send_frame(&mut s, true, 0x1, br#"{"id":1,"type":"result","success":true}"#).await;
            // Send fragmented "night" event to exercise RFC 6455 reassembly too
            let ev1 = br#"{"id":1,"type":"event","event":{"result":"night"}}"#;
            server_send_frame(&mut s, false, 0x1, &ev1[..20]).await;
            server_send_frame(&mut s, true, 0x9, b"hi").await; // interleaved ping
            server_send_frame(&mut s, true, 0x0, &ev1[20..]).await;

            // Expect pong to our ping
            let (pong_op, pong_body) = server_read_client_frame(&mut s).await;
            assert_eq!(pong_op, 0xA);
            assert_eq!(pong_body, b"hi");

            tokio::time::sleep(Duration::from_millis(80)).await;
            server_send_frame(
                &mut s,
                true,
                0x1,
                br#"{"id":1,"type":"event","event":{"result":"day"}}"#,
            )
            .await;

            tokio::time::sleep(Duration::from_millis(80)).await;
            // Drop connection to test stale fallback
            drop(s);
        });

        // 2026-01-01 23:00 UTC -> inside 20:00-07:30 UTC fallback window
        let (clk_ctrl, clk) = FakeClock::new(1767308400.0);
        let fallback = Dimmer::new("20:00-07:30@0.25:42", "UTC").unwrap();
        let timing = HaDimTiming {
            connect_timeout: Duration::from_secs(2),
            ping_interval: Duration::from_secs(60),
            pong_timeout: Duration::from_secs(5),
            initial_backoff: Duration::from_secs(60),
            max_backoff: Duration::from_secs(60),
            auth_fail_backoff: Duration::from_secs(60),
        };
        let ha = Arc::new(
            HaDimmer::with_timing(
                &format!("http://{addr}"),
                tok_path.to_string_lossy().into_owned(),
                "area:office",
                None,
                0.25,
                40,
                60.0,
                Some(fallback),
                clk,
                timing,
            )
            .unwrap(),
        );

        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(Arc::clone(&ha).run(rx));

        // Wait for initial "night" event
        let mut saw_night = false;
        for _ in 0..40 {
            let st = ha.status(clk_ctrl.now(), false);
            if st["ha_connected"] == true && st["source"] == "ha" && st["mode"] == "night" {
                saw_night = true;
                assert_eq!(st["factor"], 0.25);
                assert_eq!(ha.factor_and_floor(clk_ctrl.now()), (0.25, 40));
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(saw_night, "expected HA night mode");

        // Wait for "day" transition
        let mut saw_day = false;
        for _ in 0..40 {
            let st = ha.status(clk_ctrl.now(), false);
            if st["source"] == "ha" && st["mode"] == "day" {
                saw_day = true;
                assert_eq!(st["factor"], 1.0);
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(saw_day, "expected HA day mode");

        // Wait for server disconnect
        server.await.unwrap();
        let mut saw_disc = false;
        for _ in 0..40 {
            if ha.status(clk_ctrl.now(), false)["ha_connected"] == false {
                saw_disc = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(saw_disc, "expected disconnect");

        // Within stale window (30s < 60s): last known HA state ("day") still holds
        clk_ctrl.advance(30.0);
        assert_eq!(ha.factor(clk_ctrl.now()), 1.0);
        assert_eq!(ha.status(clk_ctrl.now(), false)["source"], "ha");

        // Past stale window (65s > 60s): falls back to schedule (23:01 UTC -> dimmed 0.25, floor 42)
        clk_ctrl.advance(35.0);
        assert_eq!(ha.factor_and_floor(clk_ctrl.now()), (0.25, 42));
        let pub_st = ha.status(clk_ctrl.now(), false);
        assert_eq!(pub_st["source"], "fallback");
        assert!(!pub_st.as_object().unwrap().contains_key("url"));
        assert!(!pub_st.as_object().unwrap().contains_key("last_error"));

        let priv_st = ha.status(clk_ctrl.now(), true);
        assert!(priv_st["url"].as_str().unwrap().contains("/api/websocket"));
        assert!(!priv_st.to_string().contains("test-ha-token"));
        assert!(!priv_st.to_string().contains("ha_token"));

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

        let (clk_ctrl, clk) = FakeClock::new(1000.0);
        let ha = Arc::new(
            HaDimmer::with_timing(
                &format!("http://{addr}"),
                tok_path.to_string_lossy().into_owned(),
                "area:office",
                None,
                0.25,
                NIGHT_FLOOR,
                60.0,
                None,
                clk,
                HaDimTiming::default(),
            )
            .unwrap(),
        );

        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(Arc::clone(&ha).run(rx));

        let mut saw_err = false;
        for _ in 0..40 {
            let st = ha.status(clk_ctrl.now(), true);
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
}
