//! DisplayService implementing the DisplayApi contract (docs/plan.md §6 + docs/plan-v2.md).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::cluster::rdma_topology::{parse_rdma_topology, RdmaTopologyStore};
use crate::display::board::{
    atomic_write_bytes, dim_image, expand_user, system_clock, Board, Clock, Dimmer, Peaks,
    NIGHT_FLOOR, RATE_FIELDS, ROTATE_S, SAVE_EVERY_S, TICK_S, TTL_S,
};
use crate::display::canvas::{H, W};
use crate::display::ha_dim::HaDimmer;
use crate::display::layouts::{self, NodeState, LAYOUTS};
use crate::display::png;
use crate::display::sink::FrameSink;
use crate::stats::{NodePowerSample, StatsStore};
use crate::types::{DisplayApi, DisplayConfig, NodeMetrics, SamplerApi};

const NUMERIC_INGEST_FIELDS: [&str; 13] = [
    "gpu",
    "mem_gb",
    "mem_total_gb",
    "running",
    "temp",
    "watts",
    "cpu",
    RATE_FIELDS[0],
    RATE_FIELDS[1],
    RATE_FIELDS[2],
    RATE_FIELDS[3],
    RATE_FIELDS[4],
    RATE_FIELDS[5],
];

struct DisplayInner {
    board: Board,
    mirror_enabled: bool,
    tick_seq: u64,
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
        if cfg.layout != "auto" && !LAYOUTS.contains(&cfg.layout.as_str()) {
            return Err(format!("unknown display layout: {:?}", cfg.layout));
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

        let peaks = Peaks::new(None, Arc::clone(&clock));
        let board = Board::new(
            cfg.nodes,
            &cfg.layout,
            None,
            Arc::clone(&clock),
            Some(peaks),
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
                tick_seq: 0,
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

    fn load_state(&self) {
        let Some(ref sf) = self.state_file else {
            return;
        };
        let path = expand_user(sf);
        let Ok(raw) = std::fs::read(&path) else {
            return;
        };
        let Ok(Value::Object(doc)) = serde_json::from_slice::<Value>(&raw) else {
            return;
        };
        let mut inner = self.inner.lock().expect("display mutex poisoned");
        if let Some(saved_layout) = doc.get("layout").and_then(|v| v.as_str()) {
            if saved_layout == "auto" || LAYOUTS.contains(&saved_layout) {
                inner.board.pin(saved_layout);
            }
        }
        if let Some(saved_mirror) = doc.get("mirror_enabled").and_then(|v| v.as_bool()) {
            inner.mirror_enabled = saved_mirror;
        }
        if let Some(saved_peaks) = doc.get("peaks") {
            if saved_peaks.is_object() {
                inner.board.peaks.load_peaks(saved_peaks);
            }
        }
    }

    fn save_state_locked(&self, inner: &mut DisplayInner) {
        let Some(ref sf) = self.state_file else {
            return;
        };
        let body = json!({
            "layout": inner.board.pinned,
            "mirror_enabled": inner.mirror_enabled,
            "peaks": inner.board.peaks.dump_peaks(),
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return;
        };
        let path = expand_user(sf);
        if atomic_write_bytes(&path, &bytes).is_ok() {
            inner.board.peaks.dirty = false;
            inner.state_saved_at = (self.clock)();
        }
    }

    /// Persist display state atomically (pin, mirror flag, and learned peaks).
    pub fn save_state(&self) {
        let mut inner = self.inner.lock().expect("display mutex poisoned");
        self.save_state_locked(&mut inner);
    }

    fn poll_sampler_updates(&self) -> Vec<(String, f64, NodeMetrics)> {
        let Some(ref sampler) = self.sampler else {
            return Vec::new();
        };
        let names = {
            let inner = self.inner.lock().expect("display mutex poisoned");
            inner.board.names.clone()
        };
        let mut updates = Vec::new();
        for name in names {
            if let Some(nm) = sampler.node_metrics(&name) {
                if nm.ok {
                    if let Some(ts) = nm.fetched_at {
                        updates.push((name, ts, nm));
                    }
                }
            }
        }
        updates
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

    /// Advance one display tick: poll sampler, update history/peaks, render, and push to mirror sink.
    pub async fn tick(&self) {
        let updates = self.poll_sampler_updates();

        let (mirror_enabled, dim_factor, dim_floor, rgb, tick_now, power_samples) = {
            let mut inner = self.inner.lock().expect("display mutex poisoned");
            if !updates.is_empty() {
                inner.board.apply_sampler_updates(updates);
            }
            inner.tick_seq += 1;
            inner.rgb_cache.clear();
            inner.png_cache.clear();
            inner.board.tick();

            let current_layout = inner.board.layout(None);
            let rgb = render_rgb_locked(&mut inner, &current_layout)
                .expect("current layout must be valid");

            let now = (self.clock)();
            let power_samples: Vec<NodePowerSample> = if self.stats_store.get().is_some() {
                inner
                    .board
                    .nodes()
                    .into_iter()
                    .filter_map(|v| {
                        if !v.fresh() {
                            return None;
                        }
                        let watts = v.watts?;
                        if !watts.is_finite() || watts < 0.0 {
                            return None;
                        }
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

            let (dim_factor, dim_floor) = self
                .dimmer
                .as_ref()
                .map(|d| d.factor_and_floor(now))
                .unwrap_or((1.0, NIGHT_FLOOR));

            (
                inner.mirror_enabled,
                dim_factor,
                dim_floor,
                rgb,
                now,
                power_samples,
            )
        };

        if let Some(store) = self.stats_store.get() {
            if !power_samples.is_empty() {
                store.record_power_tick(tick_now, &power_samples);
            }
        }

        if mirror_enabled {
            if let Some(ref sink) = self.sink {
                if dim_factor < 1.0 {
                    let mirrored = dim_image(&rgb, dim_factor, dim_floor);
                    let _ = sink.push(&mirrored).await;
                } else {
                    let _ = sink.push(&rgb).await;
                }
            }
        }
    }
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

impl DisplayApi for DisplayService {
    fn layouts(&self) -> Vec<&'static str> {
        LAYOUTS.to_vec()
    }

    fn state(&self, private: bool) -> Value {
        let updates = self.poll_sampler_updates();

        let (
            pinned,
            current,
            rotate_s,
            dim_factor,
            dim_status,
            views,
            sources,
            seen_map,
            rates_seen_map,
            mirror_enabled,
        ) = {
            let mut inner = self.inner.lock().expect("display mutex poisoned");
            if !updates.is_empty() {
                inner.board.apply_sampler_updates(updates);
            }
            let now = (self.clock)();
            let snap = inner.board.nodes_snapshot();
            let (dim_factor, _) = self
                .dimmer
                .as_ref()
                .map(|d| d.factor_and_floor(now))
                .unwrap_or((1.0, NIGHT_FLOOR));
            let dim_status = self.dimmer.as_ref().and_then(|d| d.status(now, private));
            (
                inner.board.pinned.clone(),
                inner.board.layout(Some(now)),
                inner.board.rotate_s,
                dim_factor,
                dim_status,
                snap.views,
                snap.sources,
                snap.seen_at,
                snap.rates_seen_at,
                inner.mirror_enabled,
            )
        };

        let mirror_info = match self.sink {
            Some(ref sink) => sink.status(private, mirror_enabled),
            None => {
                if private {
                    json!({
                        "enabled": mirror_enabled,
                        "sent": 0,
                        "last_sent_at": Value::Null,
                        "last_ok": Value::Null,
                        "url": Value::Null,
                        "last_error": Value::Null,
                    })
                } else {
                    json!({
                        "enabled": mirror_enabled,
                        "sent": 0,
                        "last_sent_at": Value::Null,
                        "last_ok": Value::Null,
                    })
                }
            }
        };

        let nodes_json: Vec<Value> = views
            .into_iter()
            .map(|v| {
                let src = sources.get(&v.name).copied().unwrap_or("none");
                let seen_at = seen_map.get(&v.name).copied().flatten();
                let rates_seen_at = rates_seen_map.get(&v.name).copied().flatten();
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
        let mut inner = self.inner.lock().expect("display mutex poisoned");
        let name = resolve_layout_locked(&inner, layout)?;
        render_rgb_locked(&mut inner, &name)
    }

    fn frame_png(&self, layout: Option<&str>) -> Result<Vec<u8>, String> {
        let mut inner = self.inner.lock().expect("display mutex poisoned");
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
        let mut inner = self.inner.lock().expect("display mutex poisoned");
        if !inner.board.pin(layout) {
            return Err(format!("unknown layout: {:?}", layout));
        }
        self.save_state_locked(&mut inner);
        Ok(json!({
            "ok": true,
            "layout": inner.board.pinned,
            "current": inner.board.layout(None),
        }))
    }

    fn set_mirror(&self, enabled: bool) -> Value {
        let mut inner = self.inner.lock().expect("display mutex poisoned");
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
        let Some(node) = obj.get("node").and_then(|v| v.as_str()) else {
            return Err("ingest payload missing valid 'node'".to_string());
        };
        if node.is_empty() {
            return Err("ingest payload missing valid 'node'".to_string());
        }
        for field_name in NUMERIC_INGEST_FIELDS {
            if let Some(val) = obj.get(field_name) {
                if !val.is_null() && !val.is_number() {
                    return Err(format!(
                        "ingest field {:?} must be a number or null",
                        field_name
                    ));
                }
            }
        }
        if let Some(val) = obj.get("worker") {
            if !val.is_null() && !val.is_boolean() {
                return Err("ingest field 'worker' must be a boolean".to_string());
            }
        }
        if let Some(val) = obj.get("follows") {
            if !val.is_null() && !val.is_string() {
                return Err("ingest field 'follows' must be a string or null".to_string());
            }
        }
        if let Some(val) = obj.get("chip") {
            if !val.is_null() && !val.is_string() {
                return Err("ingest field 'chip' must be a string or null".to_string());
            }
        }
        for field_name in ["cpu_cores", "gpu_cores"] {
            if let Some(val) = obj.get(field_name) {
                if !val.is_null() && !val.is_number() {
                    return Err(format!(
                        "ingest field {:?} must be a number or null",
                        field_name
                    ));
                }
            }
        }
        if let Some(val) = obj.get("latch") {
            if !val.is_null() && !val.is_object() {
                return Err("ingest field 'latch' must be an object or null".to_string());
            }
        }
        if let Some(val) = obj.get("rdma_topology") {
            if !val.is_null() && !val.is_array() {
                return Err("ingest field 'rdma_topology' must be an array or null".to_string());
            }
        }

        let mut inner = self.inner.lock().expect("display mutex poisoned");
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
        let kf = self.ingest_key_file.as_deref()?;
        if kf.is_empty() {
            return None;
        }
        let path = expand_user(kf);
        let raw = std::fs::read_to_string(path).ok()?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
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

        let svc2 = DisplayService::with_clock(cfg, None, clk).unwrap();
        let st2 = svc2.state(false);
        assert_eq!(st2["layout"], "quad");
        assert_eq!(st2["current"], "quad");
        assert_eq!(st2["mirror"]["enabled"], true);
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
