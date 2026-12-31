//! DisplayService implementing the DisplayApi contract (docs/plan.md §6 + docs/plan-v2.md).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::cluster::rdma_topology::{parse_rdma_topology, RdmaTopologyStore};
use crate::display::board::{
    dim_image, system_clock, Board, Clock, Dimmer, NIGHT_FLOOR, RATE_FIELDS, ROTATE_S,
    SAVE_EVERY_S, TICK_S, TTL_S,
};
use crate::display::canvas::{H, W};
use crate::display::ha_dim::HaDimmer;
use crate::display::layouts::{self, NodeState, LAYOUTS};
use crate::display::png;
use crate::display::sink::FrameSink;
use crate::stats::{NodePowerSample, StatsStore};
use crate::types::{DisplayApi, DisplayConfig, NodeMetrics, SamplerApi};
use crate::util::{atomic_write_bytes, expand_tilde, read_secret_file};

const NUMERIC_INGEST_FIELDS: [&str; 18] = [
    "gpu",
    "mem_gb",
    "mem_total_gb",
    "running",
    "temp",
    "watts",
    "cpu",
    "load_1m",
    "load_5m",
    "load_15m",
    "cpu_cores",
    "gpu_cores",
    RATE_FIELDS[0],
    RATE_FIELDS[1],
    RATE_FIELDS[2],
    RATE_FIELDS[3],
    RATE_FIELDS[4],
    RATE_FIELDS[5],
];

/// Other typed ingest fields: name, accepted JSON type, and how the error names that type.
type TypedField = (&'static str, fn(&Value) -> bool, &'static str);
const TYPED_INGEST_FIELDS: [TypedField; 5] = [
    ("worker", Value::is_boolean, "a boolean"),
    ("follows", Value::is_string, "a string or null"),
    ("chip", Value::is_string, "a string or null"),
    ("latch", Value::is_object, "an object or null"),
    ("rdma_topology", Value::is_array, "an array or null"),
];

struct DisplayInner {
    board: Board,
    mirror_enabled: bool,
    rgb_cache: HashMap<String, Vec<u8>>,
    png_cache: HashMap<String, Vec<u8>>,
    state_saved_at: f64,
}

enum ActiveDimmer {
    Schedule(Dimmer),
    HomeAssistant(Arc<HaDimmer>),
}

impl ActiveDimmer {
    fn factor_and_floor(&self, now: f64) -> (f64, u8) {
        match self {
            ActiveDimmer::Schedule(d) => (d.factor(now), d.floor),
            ActiveDimmer::HomeAssistant(ha) => ha.factor_and_floor(now),
        }
    }

    fn status(&self, now: f64, private: bool) -> Option<Value> {
        match self {
            ActiveDimmer::Schedule(_) => None,
            ActiveDimmer::HomeAssistant(ha) => Some(ha.status(now, private)),
        }
    }
}

/// Manages cluster display state, rendering, caching, persistence, and mirroring.
pub struct DisplayService {
    sampler: Option<Arc<dyn SamplerApi>>,
    clock: Clock,
    ingest_key_file: Option<String>,
    state_file: Option<String>,
    dimmer: Option<ActiveDimmer>,
    sink: Option<Arc<FrameSink>>,
    stats_store: OnceLock<Arc<StatsStore>>,
    rdma_topology: OnceLock<Arc<RdmaTopologyStore>>,
    inner: Mutex<DisplayInner>,
}

impl DisplayService {
    pub fn new(
        cfg: DisplayConfig,
        sampler: Option<Arc<dyn SamplerApi>>,
    ) -> Result<Arc<Self>, String> {
        Self::with_clock(cfg, sampler, system_clock())
    }

    pub fn with_clock(
        cfg: DisplayConfig,
        sampler: Option<Arc<dyn SamplerApi>>,
        clock: Clock,
    ) -> Result<Arc<Self>, String> {
        if cfg.nodes.is_empty() {
            return Err("display.nodes must not be empty".to_string());
        }
        let rotate_s = if cfg.rotate_s > 0.0 {
            cfg.rotate_s
        } else {
            ROTATE_S
        };
        let ttl_s = if cfg.ttl_s >= 0.0 { cfg.ttl_s } else { TTL_S };

        let schedule_dimmer = match cfg.dim.as_deref() {
            Some(spec) if !spec.is_empty() => Some(Dimmer::new(spec, &cfg.tz)?),
            _ => None,
        };

        let dimmer = match cfg.ha_dim {
            Some(ha_cfg) => {
                let level = match ha_cfg.level {
                    Some(lvl) => lvl,
                    None => schedule_dimmer
                        .as_ref()
                        .map(|d| d.level)
                        .ok_or_else(|| {
                            "display.ha_dim.level is required when display.dim is not set"
                                .to_string()
                        })?,
                };
                let floor = ha_cfg
                    .floor
                    .or_else(|| schedule_dimmer.as_ref().map(|d| d.floor))
                    .unwrap_or(NIGHT_FLOOR);
                let ha = HaDimmer::new(
                    &ha_cfg.url,
                    ha_cfg.token_file,
                    &ha_cfg.lights,
                    ha_cfg.sun_entity,
                    level,
                    floor,
                    ha_cfg.stale_s,
                    ha_cfg.allow_insecure_http,
                    schedule_dimmer,
                    Arc::clone(&clock),
                )?;
                Some(ActiveDimmer::HomeAssistant(Arc::new(ha)))
            }
            None => schedule_dimmer.map(ActiveDimmer::Schedule),
        };

        let sink = match cfg.mirror.url.as_deref() {
            Some(url) if !url.is_empty() => Some(Arc::new(FrameSink::new(
                url,
                cfg.mirror.key_file.clone(),
                Duration::from_secs(5),
                Arc::clone(&clock),
            )?)),
            _ => None,
        };

        let board = Board::new(
            cfg.nodes,
            &cfg.layout,
            None,
            Arc::clone(&clock),
            None,
            ttl_s,
            rotate_s,
        )?;

        let svc = Arc::new(Self {
            sampler,
            clock,
            ingest_key_file: cfg.ingest_key_file,
            state_file: cfg.state_file,
            dimmer,
            sink,
            stats_store: OnceLock::new(),
            rdma_topology: OnceLock::new(),
            inner: Mutex::new(DisplayInner {
                board,
                mirror_enabled: cfg.mirror.enabled,
                rgb_cache: HashMap::new(),
                png_cache: HashMap::new(),
                state_saved_at: 0.0,
            }),
        });

        svc.load_state();
        Ok(svc)
    }

    /// Attach a `StatsStore` to receive 1 Hz per-node power samples for Wh/kWh accounting.
    pub fn set_stats_store(&self, store: Arc<StatsStore>) {
        let _ = self.stats_store.set(store);
    }

    /// Attach an `RdmaTopologyStore` to receive live per-node TB5 hardware topology from `/ingest`.
    pub fn set_rdma_topology(&self, store: Arc<RdmaTopologyStore>) {
        let _ = self.rdma_topology.set(store);
    }

    pub fn is_node_latch_busy(&self, box_name: &str) -> bool { self.lock().board.is_node_latch_busy(box_name) }

    fn lock(&self) -> MutexGuard<'_, DisplayInner> {
        self.inner.lock().expect("display mutex poisoned")
    }

    fn load_state(&self) {
        let Some(ref sf) = self.state_file else {
            return;
        };
        let Ok(raw) = std::fs::read(expand_tilde(sf)) else {
            return;
        };
        let Ok(Value::Object(doc)) = serde_json::from_slice::<Value>(&raw) else {
            return;
        };
        let mut inner = self.lock();
        if let Some(saved_layout) = doc.get("layout").and_then(Value::as_str) {
            inner.board.pin(saved_layout);
        }
        // A saved "on" means nothing without a sink to deliver frames to.
        if let (Some(_), Some(saved_mirror)) = (
            &self.sink,
            doc.get("mirror_enabled").and_then(Value::as_bool),
        ) {
            inner.mirror_enabled = saved_mirror;
        }
        if let Some(saved_peaks) = doc.get("peaks") {
            inner.board.peaks.load_peaks(saved_peaks);
        }
    }

    fn save_state_locked(&self, inner: &mut DisplayInner) {
        let Some(ref sf) = self.state_file else {
            return;
        };
        let body = json!({
            "layout": inner.board.pinned(),
            "mirror_enabled": inner.mirror_enabled,
            "peaks": inner.board.peaks.dump_peaks(),
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return;
        };
        if atomic_write_bytes(&expand_tilde(sf), &bytes, Some(0o600)).is_ok() {
            inner.board.peaks.dirty = false;
            inner.state_saved_at = (self.clock)();
        }
    }

    /// Persist display state atomically (pin, mirror flag, and learned peaks).
    pub fn save_state(&self) {
        self.save_state_locked(&mut self.lock());
    }

    fn poll_sampler_updates(&self) -> Vec<(String, f64, NodeMetrics)> {
        let Some(ref sampler) = self.sampler else {
            return Vec::new();
        };
        let names = self.lock().board.names.clone();
        names
            .into_iter()
            .filter_map(|name| {
                let metrics = sampler.node_metrics(&name).filter(|m| m.ok)?;
                let fetched_at = metrics.fetched_at?;
                Some((name, fetched_at, metrics))
            })
            .collect()
    }

    fn dim_factor_and_floor(&self, now: f64) -> (f64, u8) {
        self.dimmer
            .as_ref()
            .map_or((1.0, NIGHT_FLOOR), |d| d.factor_and_floor(now))
    }

    /// Spawn the 1 Hz background display tick loop (and HA dimmer loop when configured); saves state atomically on shutdown.
    pub fn start(self: &Arc<Self>, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let svc = Arc::clone(self);
        let ha_handle = match svc.dimmer {
            Some(ActiveDimmer::HomeAssistant(ref ha)) => {
                Some(tokio::spawn(Arc::clone(ha).run(shutdown.clone())))
            }
            _ => None,
        };
        tokio::spawn(async move {
            loop {
                if *shutdown.borrow() {
                    break;
                }
                let started = Instant::now();
                svc.tick().await;
                let elapsed = started.elapsed();
                let wait = Duration::from_secs_f64(TICK_S).saturating_sub(elapsed);
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    res = shutdown.changed() => {
                        if res.is_err() || *shutdown.borrow() {
                            break;
                        }
                    }
                }
            }
            if let Some(h) = ha_handle {
                let _ = h.await;
            }
            svc.save_state();
        })
    }

    /// Poll the sampler, update history and peaks, and push a mirror frame if enabled.
    pub async fn tick(&self) {
        let updates = self.poll_sampler_updates();

        let (mirror_frame, now, power_samples) = {
            let mut inner = self.lock();
            apply_sampler_updates_locked(&mut inner, updates);
            inner.rgb_cache.clear();
            inner.png_cache.clear();
            inner.board.tick();

            let mirror_frame = self
                .sink
                .as_ref()
                .filter(|_| inner.mirror_enabled)
                .map(|sink| {
                    let layout = inner.board.layout(None);
                    let rgb = render_rgb_locked(&mut inner, &layout)
                        .expect("current layout must be valid");
                    (sink, rgb)
                });

            let now = (self.clock)();
            let power_samples: Vec<NodePowerSample> = if self.stats_store.get().is_some() {
                inner
                    .board
                    .nodes()
                    .into_iter()
                    .filter(|v| v.fresh())
                    .filter_map(|v| {
                        let watts = v.watts.filter(|w| w.is_finite() && *w >= 0.0)?;
                        Some(NodePowerSample {
                            node: v.name,
                            watts,
                            active: v.state == NodeState::Live,
                        })
                    })
                    .collect()
            } else {
                Vec::new()
            };

            if self.state_file.is_some()
                && inner.board.peaks.dirty
                && (now - inner.state_saved_at >= SAVE_EVERY_S)
            {
                self.save_state_locked(&mut inner);
            }

            (mirror_frame, now, power_samples)
        };

        if let Some(store) = self.stats_store.get() {
            if !power_samples.is_empty() {
                store.record_power_tick(now, &power_samples);
            }
        }

        if let Some((sink, rgb)) = mirror_frame {
            let (factor, floor) = self.dim_factor_and_floor(now);
            let _ = sink.push(&dim_image(&rgb, factor, floor)).await;
        }
    }
}

fn idle_mirror_status(private: bool, enabled: bool) -> Value {
    let mut status = json!({
        "enabled": enabled,
        "sent": 0,
        "last_sent_at": Value::Null,
        "last_ok": Value::Null,
    });
    if private {
        status["url"] = Value::Null;
        status["last_error"] = Value::Null;
    }
    status
}

fn render_rgb_locked(inner: &mut DisplayInner, layout_name: &str) -> Result<Vec<u8>, String> {
    if let Some(cached) = inner.rgb_cache.get(layout_name) {
        return Ok(cached.clone());
    }
    let views = inner.board.nodes();
    let rgb = layouts::render(layout_name, &views)?.into_bytes();
    inner.rgb_cache.insert(layout_name.to_string(), rgb.clone());
    Ok(rgb)
}

fn resolve_layout_locked(inner: &DisplayInner, layout: Option<&str>) -> Result<String, String> {
    let name = match layout {
        Some(l) => l.to_string(),
        None => inner.board.layout(None),
    };
    if !LAYOUTS.contains(&name.as_str()) {
        return Err(format!("unknown layout: {:?}", name));
    }
    Ok(name)
}

/// Feed sampler readings to the board and drop frames rendered from the older readings.
fn apply_sampler_updates_locked(
    inner: &mut DisplayInner,
    updates: Vec<(String, f64, NodeMetrics)>,
) {
    if updates.is_empty() {
        return;
    }
    inner.board.apply_sampler_updates(updates);
    inner.rgb_cache.clear();
    inner.png_cache.clear();
}

impl DisplayApi for DisplayService {
    fn layouts(&self) -> Vec<&'static str> {
        LAYOUTS.to_vec()
    }

    fn state(&self, private: bool) -> Value {
        let updates = self.poll_sampler_updates();

        let mut inner = self.lock();
        apply_sampler_updates_locked(&mut inner, updates);
        let now = (self.clock)();
        let snap = inner.board.nodes_snapshot();
        let (dim_factor, _) = self.dim_factor_and_floor(now);
        let dim_status = self.dimmer.as_ref().and_then(|d| d.status(now, private));
        let pinned = inner.board.pinned();
        let current = inner.board.layout(Some(now));
        let rotate_s = inner.board.rotate_s;
        let mirror_enabled = inner.mirror_enabled;
        drop(inner);

        let mirror_info = match self.sink {
            Some(ref sink) => sink.status(private, mirror_enabled),
            None => idle_mirror_status(private, mirror_enabled),
        };

        let nodes_json: Vec<Value> = snap
            .views
            .into_iter()
            .map(|v| {
                let src = snap.sources.get(&v.name).copied().unwrap_or("none");
                let seen_at = snap.seen_at.get(&v.name).copied().flatten();
                let rates_seen_at = snap.rates_seen_at.get(&v.name).copied().flatten();
                json!({
                    "name": v.name,
                    "state": v.state.as_str(),
                    "source": src,
                    "age": v.age,
                    "seen_at": seen_at,
                    "rates_seen_at": rates_seen_at,
                    "gpu": v.gpu,
                    "mem": v.mem,
                    "dec": v.dec,
                    "pre": v.pre,
                    "temp": v.temp,
                    "watts": v.watts,
                    "cpu": v.cpu,
                    "load_1m": v.load_1m,
                    "load_5m": v.load_5m,
                    "load_15m": v.load_15m,
                    "tp": v.tp,
                    "mem_total_gb": v.mem_total_gb,
                    "chip": v.chip,
                    "cpu_cores": v.cpu_cores,
                    "gpu_cores": v.gpu_cores,
                    "latch": v.latch,
                    "rdma_ports": v.rdma_ports,
                })
            })
            .collect();

        let mut out = json!({
            "layouts": LAYOUTS,
            "layout": pinned,
            "current": current,
            "rotate_s": rotate_s,
            "tick_s": TICK_S,
            "dim_factor": dim_factor,
            "nodes": nodes_json,
            "mirror": mirror_info,
        });
        if let Some(ds) = dim_status {
            out["dim"] = ds;
        }
        out
    }

    fn frame_rgb(&self, layout: Option<&str>) -> Result<Vec<u8>, String> {
        let mut inner = self.lock();
        let name = resolve_layout_locked(&inner, layout)?;
        render_rgb_locked(&mut inner, &name)
    }

    fn frame_png(&self, layout: Option<&str>) -> Result<Vec<u8>, String> {
        let mut inner = self.lock();
        let name = resolve_layout_locked(&inner, layout)?;
        if let Some(cached) = inner.png_cache.get(&name) {
            return Ok(cached.clone());
        }
        let rgb = render_rgb_locked(&mut inner, &name)?;
        let encoded = png::encode_rgb(&rgb, W as u32, H as u32)?;
        inner.png_cache.insert(name, encoded.clone());
        Ok(encoded)
    }

    fn select(&self, layout: &str) -> Result<Value, String> {
        let mut inner = self.lock();
        if !inner.board.pin(layout) {
            return Err(format!("unknown layout: {:?}", layout));
        }
        self.save_state_locked(&mut inner);
        Ok(json!({
            "ok": true,
            "layout": inner.board.pinned(),
            "current": inner.board.layout(None),
        }))
    }

    fn set_mirror(&self, enabled: bool) -> Value {
        let mut inner = self.lock();
        inner.mirror_enabled = enabled;
        if !enabled {
            if let Some(ref sink) = self.sink {
                sink.reset();
            }
        }
        self.save_state_locked(&mut inner);
        json!({
            "ok": true,
            "enabled": inner.mirror_enabled,
        })
    }

    fn ingest(&self, payload: &Value) -> Result<(), String> {
        let Some(obj) = payload.as_object() else {
            return Err("ingest payload must be a JSON object".to_string());
        };
        let Some(node) = obj
            .get("node")
            .and_then(Value::as_str)
            .filter(|n| !n.is_empty())
        else {
            return Err("ingest payload missing valid 'node'".to_string());
        };
        let mistyped = |name: &str, accepts: fn(&Value) -> bool| {
            obj.get(name)
                .is_some_and(|v| !v.is_null() && !accepts(v))
        };
        for name in NUMERIC_INGEST_FIELDS {
            if mistyped(name, Value::is_number) {
                return Err(format!("ingest field {name:?} must be a number or null"));
            }
        }
        for (name, accepts, kind) in TYPED_INGEST_FIELDS {
            if mistyped(name, accepts) {
                return Err(format!("ingest field '{name}' must be {kind}"));
            }
        }

        let mut inner = self.lock();
        inner.board.ingest(payload)?;
        inner.rgb_cache.clear();
        inner.png_cache.clear();
        drop(inner);
        if let (Some(store), Some(ports)) = (
            self.rdma_topology.get(),
            parse_rdma_topology(obj.get("rdma_topology")),
        ) {
            store.update_node(node, ports);
        }
        Ok(())
    }

    fn ingest_key(&self) -> Option<String> {
        read_secret_file(self.ingest_key_file.as_deref())
            .ok()
            .flatten()
            .filter(|key| !key.is_empty())
    }

    fn load_5m_summary(&self) -> Option<Value> {
        let updates = self.poll_sampler_updates();
        let mut inner = self.lock();
        apply_sampler_updates_locked(&mut inner, updates);
        inner.board.load_5m_summary()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::MirrorConfig;
    use bytes::Bytes;
    use http::{Request, Response, StatusCode};
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    struct FakeClock(Arc<Mutex<f64>>);

    impl FakeClock {
        fn new(now: f64) -> (Self, Clock) {
            let cell = Arc::new(Mutex::new(now));
            let cell_cl = Arc::clone(&cell);
            let clk: Clock = Arc::new(move || *cell_cl.lock().unwrap());
            (Self(cell), clk)
        }

        fn advance(&self, secs: f64) {
            *self.0.lock().unwrap() += secs;
        }

        fn now(&self) -> f64 {
            *self.0.lock().unwrap()
        }
    }

    struct FakeSampler {
        data: Mutex<HashMap<String, NodeMetrics>>,
    }

    impl FakeSampler {
        fn new() -> Self {
            Self {
                data: Mutex::new(HashMap::new()),
            }
        }
    }

    impl SamplerApi for FakeSampler {
        fn snapshot(&self) -> Value {
            json!({})
        }

        fn node_metrics(&self, box_name: &str) -> Option<NodeMetrics> {
            self.data.lock().unwrap().get(box_name).cloned()
        }

        fn raw_progress(&self, _backend_name: &str) -> Option<crate::types::RawProgressCounters> {
            None
        }
    }

    fn base_cfg() -> DisplayConfig {
        DisplayConfig {
            enabled: true,
            nodes: vec!["studio1".into(), "studio2".into()],
            layout: "auto".into(),
            rotate_s: 15.0,
            ttl_s: 10.0,
            ingest_key_file: None,
            state_file: None,
            dim: None,
            tz: "UTC".into(),
            ha_dim: None,
            mirror: MirrorConfig {
                enabled: false,
                url: None,
                key_file: None,
            },
        }
    }

    async fn spawn_relay() -> (String, Arc<Mutex<Vec<Vec<u8>>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let frames = Arc::new(Mutex::new(Vec::new()));
        let frames_cl = Arc::clone(&frames);

        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let frames_conn = Arc::clone(&frames_cl);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let frames_req = Arc::clone(&frames_conn);
                        async move {
                            let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
                            frames_req.lock().unwrap().push(body);
                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from("ok")))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        (format!("http://{}", addr), frames)
    }

    #[tokio::test]
    async fn ticks_render_only_for_frame_requests_or_mirroring() {
        let (clock, now) = FakeClock::new(1000.0);
        let (url, frames) = spawn_relay().await;
        let mut cfg = base_cfg();
        cfg.layout = "rows".into();
        cfg.mirror.url = Some(url);
        let svc = DisplayService::with_clock(cfg, None, now).unwrap();
        svc.ingest(&json!({"node": "studio1", "gpu": 80})).unwrap();

        for _ in 0..3 {
            clock.advance(1.0);
            svc.tick().await;
            assert!(svc.lock().rgb_cache.is_empty());
        }
        assert!(frames.lock().unwrap().is_empty());

        let expected = layouts::render("rows", &svc.lock().board.nodes())
            .unwrap()
            .into_bytes();
        assert_eq!(svc.frame_rgb(None).unwrap(), expected);
        assert_eq!(
            svc.frame_png(None).unwrap(),
            png::encode_rgb(&expected, W as u32, H as u32).unwrap()
        );

        svc.set_mirror(true);
        clock.advance(1.0);
        svc.tick().await;
        let expected = layouts::render("rows", &svc.lock().board.nodes())
            .unwrap()
            .into_bytes();
        assert_eq!(
            frames.lock().unwrap().as_slice(),
            std::slice::from_ref(&expected)
        );
        assert_eq!(svc.frame_rgb(None).unwrap(), expected);
    }

    #[tokio::test]
    async fn tick_expires_requested_frames_without_eagerly_rendering() {
        let (clock, now) = FakeClock::new(1000.0);
        let svc = DisplayService::with_clock(base_cfg(), None, now).unwrap();
        svc.ingest(&json!({"node": "studio1", "gpu": 80})).unwrap();
        let rgb = svc.frame_rgb(Some("rows")).unwrap();
        let png = svc.frame_png(Some("rows")).unwrap();

        clock.advance(11.0);
        svc.tick().await;
        {
            let inner = svc.lock();
            assert!(inner.rgb_cache.is_empty());
            assert!(inner.png_cache.is_empty());
        }
        assert_ne!(svc.frame_rgb(Some("rows")).unwrap(), rgb);
        assert_ne!(svc.frame_png(Some("rows")).unwrap(), png);
    }

    #[tokio::test]
    async fn layouts_frame_cache_and_errors() {
        let (_clk_ctrl, clk) = FakeClock::new(1000.0);
        let svc = DisplayService::with_clock(base_cfg(), None, clk).unwrap();
        assert_eq!(svc.layouts(), vec!["rows", "cols", "quad", "spark", "focus"]);

        let rgb1 = svc.frame_rgb(None).unwrap();
        let rgb2 = svc.frame_rgb(Some("rows")).unwrap();
        assert_eq!(rgb1.len(), 24576);
        assert_eq!(rgb1, rgb2);

        let png1 = svc.frame_png(None).unwrap();
        let png2 = svc.frame_png(Some("rows")).unwrap();
        assert!(png1.starts_with(b"\x89PNG\r\n\x1a\n"));
        assert_eq!(png1, png2);

        assert!(svc.frame_rgb(Some("unknown")).is_err());
        assert!(svc.frame_png(Some("unknown")).is_err());

        svc.tick().await;
        assert_eq!(svc.frame_rgb(Some("rows")).unwrap().len(), 24576);
    }

    #[tokio::test]
    async fn select_set_mirror_and_atomic_state_persistence() {
        let td = TempDir::new().unwrap();
        let state_path = td.path().join("state.json");
        let (clk_ctrl, clk) = FakeClock::new(1000.0);

        let mut cfg = base_cfg();
        cfg.state_file = Some(state_path.to_string_lossy().into_owned());
        cfg.mirror.url = Some("http://127.0.0.1:9".into());
        let svc = DisplayService::with_clock(cfg.clone(), None, Arc::clone(&clk)).unwrap();

        assert!(svc.select("invalid").is_err());
        let res = svc.select("quad").unwrap();
        assert_eq!(res["layout"], "quad");
        svc.set_mirror(true);

        for _ in 0..65 {
            svc.ingest(&json!({"node": "studio1", "gpu": 80, "dec": 140.0, "pre": 1200.0, "running": 1}))
                .unwrap();
            svc.tick().await;
            clk_ctrl.advance(1.0);
        }

        let (tx, rx) = watch::channel(false);
        let handle = svc.start(rx);
        tx.send(true).unwrap();
        handle.await.unwrap();

        let saved: Value =
            serde_json::from_slice(&std::fs::read(&state_path).unwrap()).unwrap();
        assert_eq!(saved["layout"], "quad");
        assert_eq!(saved["mirror_enabled"], true);
        assert!(saved["peaks"].get("studio1/1|dec").is_some());

        let svc2 = DisplayService::with_clock(cfg.clone(), None, Arc::clone(&clk)).unwrap();
        let st2 = svc2.state(false);
        assert_eq!(st2["layout"], "quad");
        assert_eq!(st2["current"], "quad");
        assert_eq!(st2["mirror"]["enabled"], true);

        // Without a sink the saved flag is not restored: nothing could deliver the frames.
        let mut no_sink = cfg;
        no_sink.mirror.url = None;
        let svc3 = DisplayService::with_clock(no_sink, None, clk).unwrap();
        assert_eq!(svc3.state(false)["mirror"]["enabled"], false);
    }

    #[tokio::test]
    async fn state_poll_invalidates_cached_frames_when_sampler_data_arrives() {
        let (_clk_ctrl, clk) = FakeClock::new(1000.0);
        let sampler = Arc::new(FakeSampler::new());
        let sampler_api: Arc<dyn SamplerApi> = sampler.clone();
        let svc = DisplayService::with_clock(base_cfg(), Some(sampler_api), clk).unwrap();

        let before_rgb = svc.frame_rgb(None).unwrap();
        let before_png = svc.frame_png(None).unwrap();

        sampler.data.lock().unwrap().insert(
            "studio1".into(),
            NodeMetrics {
                fetched_at: Some(1000.0),
                ok: true,
                gpu_pct: Some(90.0),
                busy: true,
                ..NodeMetrics::default()
            },
        );
        // `state()` ingests the sampler update; the next frame must reflect it, not the cache.
        let _ = svc.state(false);
        assert_ne!(svc.frame_rgb(None).unwrap(), before_rgb);
        assert_ne!(svc.frame_png(None).unwrap(), before_png);
    }

    #[test]
    fn state_privacy_hides_url_and_last_error_and_ingest_key() {
        let td = TempDir::new().unwrap();
        let ikey = td.path().join("ingest.key");
        std::fs::write(&ikey, "  ingest-secret-token  \n").unwrap();

        let mut cfg = base_cfg();
        cfg.ingest_key_file = Some(ikey.to_string_lossy().into_owned());
        cfg.mirror = MirrorConfig {
            enabled: false,
            url: Some("http://10.0.0.99:18100".into()),
            key_file: None,
        };
        let svc = DisplayService::new(cfg, None).unwrap();
        assert_eq!(svc.ingest_key().as_deref(), Some("ingest-secret-token"));

        let pub_st = svc.state(false);
        let pub_mirror = pub_st["mirror"].as_object().unwrap();
        assert!(!pub_mirror.contains_key("url"));
        assert!(!pub_mirror.contains_key("last_error"));
        let pub_obj = pub_st.as_object().unwrap();
        for key in [
            "layouts",
            "layout",
            "current",
            "rotate_s",
            "tick_s",
            "dim_factor",
            "nodes",
            "mirror",
        ] {
            assert!(pub_obj.contains_key(key), "missing key {}", key);
        }

        let priv_st = svc.state(true);
        assert_eq!(priv_st["mirror"]["url"], "http://10.0.0.99:18100");
        assert!(priv_st["mirror"].as_object().unwrap().contains_key("last_error"));

        let svc_none = DisplayService::new(base_cfg(), None).unwrap();
        assert_eq!(svc_none.ingest_key(), None);
    }

    #[tokio::test]
    async fn agent_vs_sampler_precedence_and_ttl_aging() {
        let (clk_ctrl, clk) = FakeClock::new(1000.0);
        let sampler = Arc::new(FakeSampler::new());
        sampler.data.lock().unwrap().insert(
            "studio1".into(),
            NodeMetrics {
                fetched_at: Some(1000.0),
                ok: true,
                gpu_pct: Some(55.0),
                mem_gb: Some(128.0),
                mem_total_gb: Some(256.0),
                decode_tps: Some(30.0),
                prefill_tps: Some(500.0),
                decode_last: Some(28.0),
                prefill_last: Some(450.0),
                decode_last_age: Some(1.0),
                prefill_last_age: Some(1.0),
                busy: true,
            },
        );

        let sampler_api: Arc<dyn SamplerApi> = sampler.clone();
        let svc = DisplayService::with_clock(base_cfg(), Some(sampler_api), clk).unwrap();
        svc.tick().await;
        let st = svc.state(false);
        let n1 = &st["nodes"][0];
        let n2 = &st["nodes"][1];
        assert_eq!(n1["source"], "sampler");
        assert_eq!(n1["state"], "live");
        assert_eq!(n1["gpu"], 55.0);
        assert_eq!(n1["mem"], 50.0);
        assert_eq!(n1["dec"], 30.0);
        assert_eq!(n1["temp"], Value::Null);
        assert_eq!(n2["source"], "none");
        assert_eq!(n2["state"], "absent");

        // Fresh agent report wins WHOLE over sampler for studio1
        svc.ingest(&json!({
            "node": "studio1", "gpu": 92.0, "mem_gb": 192.0, "mem_total_gb": 256.0,
            "dec": 88.0, "pre": 0.0, "running": 1, "temp": 72.0, "watts": 300.0, "cpu": 40.0,
        }))
        .unwrap();
        svc.ingest(&json!({"node": "studio2", "gpu": 40.0, "worker": true, "follows": "studio1"}))
            .unwrap();
        svc.tick().await;
        let st = svc.state(false);
        let n1 = &st["nodes"][0];
        let n2 = &st["nodes"][1];
        assert_eq!(n1["source"], "agent");
        assert_eq!(n1["gpu"], 92.0);
        assert_eq!(n1["temp"], 72.0);
        assert_eq!(n1["dec"], 88.0);
        assert_eq!(n2["source"], "agent");
        assert_eq!(n2["tp"], "studio1");
        assert_eq!(n2["dec"], 88.0);
        assert_eq!(n2["seen_at"], json!(1000.0));
        assert_eq!(n2["rates_seen_at"], json!(1000.0));

        // Leader updates at 1002 while follower stays at 1000 -> follower's own seen_at stays 1000,
        // while mirrored rates_seen_at advances to 1002.
        clk_ctrl.advance(2.0);
        svc.ingest(&json!({
            "node": "studio1", "gpu": 95.0, "mem_gb": 192.0, "mem_total_gb": 256.0,
            "dec": 99.0, "pre": 0.0, "running": 1, "temp": 73.0, "watts": 310.0, "cpu": 42.0,
        }))
        .unwrap();
        svc.tick().await;
        let st = svc.state(false);
        let n1 = &st["nodes"][0];
        let n2 = &st["nodes"][1];
        assert_eq!(n1["seen_at"], json!(1002.0));
        assert_eq!(n1["rates_seen_at"], json!(1002.0));
        assert_eq!(n2["dec"], 99.0);
        assert_eq!(n2["seen_at"], json!(1000.0));
        assert_eq!(n2["rates_seen_at"], json!(1002.0));

        // Follower updates at 1004 while leader stays at 1002 -> follower's own seen_at advances to 1004,
        // while mirrored rates_seen_at stays at the leader's 1002 timestamp.
        clk_ctrl.advance(2.0);
        svc.ingest(&json!({"node": "studio2", "gpu": 52.0, "worker": true, "follows": "studio1"}))
            .unwrap();
        svc.tick().await;
        let st = svc.state(false);
        let n2 = &st["nodes"][1];
        assert_eq!(n2["gpu"], 52.0);
        assert_eq!(n2["dec"], 99.0);
        assert_eq!(n2["seen_at"], json!(1004.0));
        assert_eq!(n2["rates_seen_at"], json!(1002.0));

        // Agent goes silent, sampler keeps succeeding -> after ttl_s=10, studio1 falls back to sampler
        clk_ctrl.advance(11.0);
        sampler
            .data
            .lock()
            .unwrap()
            .get_mut("studio1")
            .unwrap()
            .fetched_at = Some(clk_ctrl.now());
        svc.tick().await;
        let st = svc.state(false);
        let n1 = &st["nodes"][0];
        let n2 = &st["nodes"][1];
        assert_eq!(n1["source"], "sampler");
        assert_eq!(n1["gpu"], 55.0);
        assert_eq!(n1["seen_at"], json!(clk_ctrl.now()));
        assert_eq!(n1["rates_seen_at"], json!(clk_ctrl.now()));
        assert_eq!(n1["temp"], Value::Null);
        assert_eq!(n2["state"], "stale");

        // Sampler starts failing -> ages like silent agent until ttl_s, then STALE
        sampler
            .data
            .lock()
            .unwrap()
            .get_mut("studio1")
            .unwrap()
            .ok = false;
        clk_ctrl.advance(5.0);
        svc.tick().await;
        let st = svc.state(false);
        let n1 = &st["nodes"][0];
        assert_eq!(n1["source"], "sampler");
        assert_eq!(n1["state"], "live");
        assert_eq!(n1["age"], 5);

        clk_ctrl.advance(6.0);
        svc.tick().await;
        let st = svc.state(false);
        let n1 = &st["nodes"][0];
        assert_eq!(n1["state"], "stale");
        assert_eq!(n1["age"], 11);
    }

    #[tokio::test]
    async fn dim_only_on_mirrored_frames_and_only_on_change() {
        let (clk_ctrl, clk) = FakeClock::new(1000.0);
        let (url, frames) = spawn_relay().await;
        let mut cfg = base_cfg();
        cfg.layout = "rows".into();
        cfg.dim = Some("00:00-23:59@0.25:40".into());
        cfg.mirror = MirrorConfig {
            enabled: true,
            url: Some(url),
            key_file: None,
        };
        let svc = DisplayService::with_clock(cfg, None, clk).unwrap();
        svc.ingest(&json!({"node": "studio1", "gpu": 80, "dec": 50.0, "pre": 100.0, "running": 1}))
            .unwrap();
        svc.tick().await;

        let undimmed = svc.frame_rgb(Some("rows")).unwrap();
        {
            let f = frames.lock().unwrap();
            assert_eq!(f.len(), 1);
            assert_eq!(f[0].len(), 24576);
            assert_ne!(f[0], undimmed);
        }
        assert_eq!(svc.state(false)["dim_factor"], 0.25);

        // Next tick with identical data -> frame unchanged -> NOT posted again
        clk_ctrl.advance(1.0);
        svc.tick().await;
        assert_eq!(frames.lock().unwrap().len(), 1);
    }

    #[test]
    fn ingest_validation_rejects_bad_payloads() {
        let svc = DisplayService::new(base_cfg(), None).unwrap();
        let bad_payloads = [
            Value::Null,
            json!([]),
            json!({}),
            json!({"node": 123}),
            json!({"node": "unknown-box"}),
            json!({"node": "studio1", "gpu": "bad"}),
            json!({"node": "studio1", "gpu": true}),
            json!({"node": "studio1", "dec": "fast"}),
            json!({"node": "studio1", "worker": "yes"}),
            json!({"node": "studio1", "follows": 42}),
            json!({"node": "studio1", "rdma_topology": "bad"}),
        ];
        for bad in bad_payloads {
            assert!(svc.ingest(&bad).is_err(), "expected error for {:?}", bad);
        }
    }

    #[test]
    fn ingest_updates_live_rdma_topology_store() {
        let svc = DisplayService::new(base_cfg(), None).unwrap();
        let topo = Arc::new(RdmaTopologyStore::new(Vec::new()));
        svc.set_rdma_topology(Arc::clone(&topo));

        svc.ingest(&json!({
            "node": "studio1",
            "gpu": 10.0,
            "rdma_topology": [
                {"dev": "rdma_en2", "local_uuid": "U1", "remote_uuid": "U2", "state": "active", "ipv4": "10.254.12.1"}
            ]
        }))
        .unwrap();
        svc.ingest(&json!({
            "node": "studio2",
            "gpu": 12.0,
            "rdma_topology": [
                {"dev": "rdma_en2", "local_uuid": "U2", "remote_uuid": "U1", "state": "active", "ipv4": "10.254.12.2"}
            ]
        }))
        .unwrap();

        let snap = topo.snapshot();
        assert_eq!(snap.source, "discovered");
        assert_eq!(snap.links.len(), 1);
        assert_eq!(snap.links[0].a, "studio1");
        assert_eq!(snap.links[0].b, "studio2");
        assert_eq!(snap.links[0].a_dev, "rdma_en2");
        assert_eq!(snap.links[0].b_dev, "rdma_en2");
    }

    #[tokio::test]
    async fn ha_dimmer_state_and_fallback_integration() {
        let td = TempDir::new().unwrap();
        let tok_path = td.path().join("ha_token");
        std::fs::write(&tok_path, "dummy-token-123456\n").unwrap();

        // 2026-01-01 23:00 UTC -> inside 20:00-07:30 UTC fallback window
        let (_clk_ctrl, clk) = FakeClock::new(1767308400.0);
        let mut cfg = base_cfg();
        cfg.dim = Some("20:00-07:30@0.25:40".into());
        cfg.ha_dim = Some(crate::types::HaDimConfig {
            url: "http://127.0.0.1:1".into(),
            token_file: tok_path.to_string_lossy().into_owned(),
            lights: "area:office".into(),
            sun_entity: None,
            level: None,
            floor: None,
            stale_s: 60.0,
            allow_insecure_http: false,
        });

        let svc = DisplayService::with_clock(cfg, None, clk).unwrap();
        let pub_st = svc.state(false);
        assert_eq!(pub_st["dim_factor"], 0.25);
        assert_eq!(pub_st["dim"]["source"], "fallback");
        assert_eq!(pub_st["dim"]["mode"], "night");
        assert_eq!(pub_st["dim"]["ha_connected"], false);
        assert_eq!(pub_st["dim"]["lights"], "area:office");
        assert!(!pub_st["dim"].as_object().unwrap().contains_key("url"));

        let priv_st = svc.state(true);
        assert_eq!(priv_st["dim"]["url"], "ws://127.0.0.1:1/api/websocket");
        assert!(!priv_st.to_string().contains("dummy-token"));
        assert!(!priv_st.to_string().contains("ha_token"));
    }
}
