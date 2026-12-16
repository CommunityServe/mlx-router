//! Configuration loading, strict validation, secret resolution, and CLI args (owned by V2-U1).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use crate::display::ha_dim::{build_template, parse_ws_url, DEFAULT_STALE_S};
use crate::types::{
    AppConfig, BackendConfig, BackendSpec, ClusterConfig, DisplayConfig, FeedConfig, HaDimConfig,
    MirrorConfig, MoverConfig, PeerFetchConfig, RdmaLinkConfig, RequestLogConfig, SamplerConfig,
    SidecarConfig, StatsConfig, StickyConfig, SwitchGroupConfig, SwitcherConfig, TransportMode,
    WatchdogConfig,
};
use crate::util::{expand_tilde, parse_listen, read_secret_file};

const VALID_LAYOUTS: &[&str] = &["auto", "rows", "cols", "quad", "spark", "focus"];

const TOP_KEYS: &[&str] = &[
    "listen",
    "title",
    "api_key_env",
    "api_key_file",
    "read_timeout_s",
    "probe_ttl_s",
    "backends",
    "sticky",
    "request_log",
    "feed",
    "sampler",
    "display",
    "cluster",
    "stats",
    "sidecar",
];
const SIDECAR_KEYS: &[&str] = &[
    "enabled",
    "models",
    "primary_model",
    "idle_reclaim_s",
    "backends",
];

const BACKEND_KEYS: &[&str] = &[
    "name",
    "url",
    "box",
    "mem_total_gb",
    "chip",
    "cpu_cores",
    "gpu_cores",
];
const STICKY_KEYS: &[&str] = &["table_size", "file"];
const REQUEST_LOG_KEYS: &[&str] = &["path", "max_mb"];
const STATS_KEYS: &[&str] = &["enabled", "db_path", "electricity_usd_per_kwh"];
const FEED_KEYS: &[&str] = &["size", "prompt_tail_chars"];
const SAMPLER_KEYS: &[&str] = &["interval_s", "history"];
const DISPLAY_KEYS: &[&str] = &[
    "enabled",
    "nodes",
    "layout",
    "rotate_s",
    "ttl_s",
    "ingest_key_file",
    "state_file",
    "dim",
    "tz",
    "ha_dim",
    "mirror",
];
const HA_DIM_KEYS: &[&str] = &[
    "url",
    "token_file",
    "lights",
    "sun_entity",
    "level",
    "floor",
    "stale_s",
    "allow_insecure_http",
];
const MIRROR_KEYS: &[&str] = &["enabled", "url", "key_file"];
const CLUSTER_KEYS: &[&str] = &[
    "enabled",
    "layout_dir",
    "internal_key_file",
    "cache_transfer_key_file",
    "backend_api_key_file",
    "members",
    "node_addrs",
    "rdma_links",
    "window_ports",
    "peer_fetch",
    "mover",
    "switcher",
    "watchdog",
];
const RDMA_LINK_KEYS: &[&str] = &["a", "a_dev", "a_ip", "b", "b_dev", "b_ip", "preferred"];
const PEER_FETCH_KEYS: &[&str] = &[
    "enabled",
    "transport",
    "timeout_s",
    "offer_grace_ms",
    "min_bytes_per_s",
];
const MOVER_KEYS: &[&str] = &["enabled", "interval_s", "max_concurrent"];
const SWITCHER_KEYS: &[&str] = &[
    "enabled",
    "leader",
    "up_stable_s",
    "calm_s",
    "backoff_s",
    "hold_max_s",
    "down_drain_s",
    "recover_hold_s",
    "recover_hold_max",
    "tp4_floor_mib",
    "hold_s",
    "tp2_floor_mib",
    "groups",
];
const SWITCH_GROUP_KEYS: &[&str] = &["members", "coordinator"];
const SWITCH_GROUP_SIZES: &[usize] = &[2, 4];
/// The group names and widths the model server's `/v1/internal/form` accepts; any other
/// combination is answered 400.
const WIRE_SWITCH_GROUPS: &[(&str, usize)] = &[("P12", 2), ("P34", 2), ("T4", 4)];
const WATCHDOG_KEYS: &[&str] = &["enabled", "poll_s", "stall_s", "prefill_stall_s"];

/// Configuration loading or validation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

/// CLI arguments for the `mlx-router` binary.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CliArgs {
    pub config: Option<PathBuf>,
    pub check: bool,
    pub version: bool,
}

impl CliArgs {
    const USAGE: &'static str = "Usage: mlx-router [-c|--config PATH] [--check] [--version] [-h|--help]\n       mlx-router agent --router URL [--name NODE] [--key-file PATH] [--metrics URL|none] [--interval S] [--once] [--dry-run]";

    /// Parse CLI arguments from `std::env::args_os()`, exiting with code 0 on `--help`
    /// or code 2 on invalid arguments.
    pub fn parse() -> Self {
        match Self::try_parse_from(std::env::args_os()) {
            Ok(args) => args,
            Err(msg) if msg == "__HELP__" => {
                println!("mlx-router {}\nSticky OpenAI/Anthropic proxy, live dashboard, 128x64 display, and cluster controller for mlx-serve\n\n{}", crate::VERSION, Self::USAGE);
                std::process::exit(0);
            }
            Err(msg) => {
                eprintln!("error: {msg}\n{}", Self::USAGE);
                std::process::exit(2);
            }
        }
    }

    /// Parse CLI arguments from an iterator (first element is the program name).
    pub fn try_parse_from<I, T>(iter: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString>,
    {
        let mut it = iter.into_iter().map(Into::into);
        let _prog = it.next();
        let mut out = Self::default();
        while let Some(arg) = it.next() {
            let s = arg.to_string_lossy();
            match s.as_ref() {
                "-h" | "--help" => return Err("__HELP__".to_string()),
                "-V" | "--version" => out.version = true,
                "--check" => out.check = true,
                "-c" | "--config" => {
                    let val = it
                        .next()
                        .ok_or_else(|| format!("missing value for {s}"))?;
                    out.config = Some(PathBuf::from(val));
                }
                other => {
                    if let Some(val) = other.strip_prefix("--config=") {
                        if val.is_empty() {
                            return Err("missing value for --config".to_string());
                        }
                        out.config = Some(PathBuf::from(val));
                    } else if let Some(val) = other.strip_prefix("-c=") {
                        if val.is_empty() {
                            return Err("missing value for -c".to_string());
                        }
                        out.config = Some(PathBuf::from(val));
                    } else {
                        return Err(format!("unexpected argument: {other}"));
                    }
                }
            }
        }
        Ok(out)
    }
}

/// Return the canonical default `AppConfig` matching `docs/plan.md` §4 + `docs/plan-v2.md` §5.
pub fn default_config() -> AppConfig {
    let default_backends = vec![BackendConfig {
        name: "S1".to_string(),
        url: "http://127.0.0.1:11311".to_string(),
        box_name: String::new(),
        mem_total_gb: None,
        chip: None,
        cpu_cores: None,
        gpu_cores: None,
    }];

    let default_members = default_members_from_backends(&default_backends);

    let default_node_addrs = BTreeMap::from([
        ("studio1".to_string(), "127.0.0.1".to_string()),
        ("studio2".to_string(), "10.254.12.2".to_string()),
        ("studio3".to_string(), "10.254.13.3".to_string()),
        ("studio4".to_string(), "10.254.14.4".to_string()),
    ]);

    let default_rdma_links = vec![
        RdmaLinkConfig {
            a: "studio1".to_string(),
            a_dev: "rdma_en2".to_string(),
            a_ip: "10.254.12.1".to_string(),
            b: "studio2".to_string(),
            b_dev: "rdma_en2".to_string(),
            b_ip: "10.254.12.2".to_string(),
            preferred: false,
        },
        RdmaLinkConfig {
            a: "studio1".to_string(),
            a_dev: "rdma_en13".to_string(),
            a_ip: "10.254.13.1".to_string(),
            b: "studio3".to_string(),
            b_dev: "rdma_en13".to_string(),
            b_ip: "10.254.13.3".to_string(),
            preferred: false,
        },
        RdmaLinkConfig {
            a: "studio1".to_string(),
            a_dev: "rdma_en3".to_string(),
            a_ip: "10.254.14.1".to_string(),
            b: "studio4".to_string(),
            b_dev: "rdma_en13".to_string(),
            b_ip: "10.254.14.4".to_string(),
            preferred: false,
        },
        RdmaLinkConfig {
            a: "studio2".to_string(),
            a_dev: "rdma_en4".to_string(),
            a_ip: "10.254.23.2".to_string(),
            b: "studio3".to_string(),
            b_dev: "rdma_en2".to_string(),
            b_ip: "10.254.23.3".to_string(),
            preferred: false,
        },
        RdmaLinkConfig {
            a: "studio2".to_string(),
            a_dev: "rdma_en3".to_string(),
            a_ip: "10.254.24.2".to_string(),
            b: "studio4".to_string(),
            b_dev: "rdma_en2".to_string(),
            b_ip: "10.254.24.4".to_string(),
            preferred: false,
        },
        RdmaLinkConfig {
            a: "studio3".to_string(),
            a_dev: "rdma_en4".to_string(),
            a_ip: "10.254.34.3".to_string(),
            b: "studio4".to_string(),
            b_dev: "rdma_en4".to_string(),
            b_ip: "10.254.34.4".to_string(),
            preferred: false,
        },
    ];

    AppConfig {
        listen: "0.0.0.0:11234".to_string(),
        title: "mlx-router".to_string(),
        api_key_env: Some("MLX_ROUTER_API_KEY".to_string()),
        api_key_file: None,
        read_timeout_s: 3600.0,
        probe_ttl_s: 3.0,
        backends: default_backends,
        sticky: StickyConfig {
            table_size: 4096,
            file: None,
        },
        request_log: RequestLogConfig {
            path: None,
            max_mb: 256.0,
        },
        feed: FeedConfig {
            size: 1000,
            prompt_tail_chars: 500,
        },
        sampler: SamplerConfig {
            interval_s: 1.0,
            history: 300,
        },
        display: DisplayConfig {
            enabled: false,
            nodes: vec!["studio1".to_string(), "studio2".to_string()],
            layout: "auto".to_string(),
            rotate_s: 15.0,
            ttl_s: 10.0,
            ingest_key_file: None,
            state_file: None,
            dim: None,
            tz: "UTC".to_string(),
            ha_dim: None,
            mirror: MirrorConfig {
                enabled: false,
                url: None,
                key_file: None,
            },
        },
        cluster: ClusterConfig {
            enabled: false,
            layout_dir: "~/bench/layout".to_string(),
            internal_key_file: None,
            cache_transfer_key_file: None,
            backend_api_key_file: None,
            members: default_members,
            node_addrs: default_node_addrs,
            rdma_links: default_rdma_links,
            window_ports: vec![11321, 11322, 11323, 11324],
            peer_fetch: PeerFetchConfig {
                enabled: true,
                transport: TransportMode::Auto,
                timeout_s: 30.0,
                offer_grace_ms: 5000,
                min_bytes_per_s: 50_000_000,
            },
            mover: MoverConfig {
                enabled: true,
                interval_s: 2.0,
                max_concurrent: 1,
            },
            switcher: SwitcherConfig {
                enabled: false,
                leader: Some("S1".to_string()),
                up_stable_s: 10.0,
                calm_s: 120.0,
                backoff_s: 120.0,
                hold_max_s: 4.5,
                down_drain_s: 60.0,
                recover_hold_s: 120.0,
                recover_hold_max: 32,
                tp4_floor_mib: 16384,
                hold_s: 30.0,
                tp2_floor_mib: 16384,
                groups: None,
            },
            watchdog: WatchdogConfig {
                enabled: true,
                poll_s: 5.0,
                stall_s: 120.0,
                prefill_stall_s: 300.0,
            },
        },
        stats: StatsConfig::default(),
        sidecar: SidecarConfig::default(),
    }
}

fn default_members_from_backends(backends: &[BackendConfig]) -> BTreeMap<String, Vec<String>> {
    let mut members = BTreeMap::new();
    for b in backends {
        if !b.box_name.is_empty() {
            members.insert(b.name.clone(), vec![b.box_name.clone()]);
        }
    }
    members
}

fn reject_unknown_keys(
    obj: &Map<String, Value>,
    allowed: &[&str],
    prefix: &str,
) -> Result<(), ConfigError> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            let dotted = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            return Err(ConfigError(format!("unknown config key: {dotted}")));
        }
    }
    Ok(())
}

fn require_object<'a>(val: &'a Value, path: &str) -> Result<&'a Map<String, Value>, ConfigError> {
    val.as_object()
        .ok_or_else(|| ConfigError(format!("{path} must be a JSON object")))
}

fn require_bool(val: &Value, path: &str) -> Result<bool, ConfigError> {
    val.as_bool()
        .ok_or_else(|| ConfigError(format!("{path} must be a boolean")))
}

fn require_str(val: &Value, path: &str) -> Result<String, ConfigError> {
    val.as_str()
        .map(str::to_string)
        .ok_or_else(|| ConfigError(format!("{path} must be a string")))
}

fn require_nonempty_str(val: &Value, path: &str) -> Result<String, ConfigError> {
    let s = val
        .as_str()
        .ok_or_else(|| ConfigError(format!("{path} must be a non-empty string")))?;
    if s.trim().is_empty() {
        return Err(ConfigError(format!("{path} must be a non-empty string")));
    }
    Ok(s.to_string())
}

fn require_optional_nonempty_str(val: &Value, path: &str) -> Result<Option<String>, ConfigError> {
    if val.is_null() {
        return Ok(None);
    }
    let s = val
        .as_str()
        .ok_or_else(|| ConfigError(format!("{path} must be a non-empty string or null")))?;
    if s.trim().is_empty() {
        return Err(ConfigError(format!(
            "{path} must be a non-empty string or null"
        )));
    }
    Ok(Some(s.to_string()))
}

fn require_positive_usize(val: &Value, path: &str) -> Result<usize, ConfigError> {
    let n = val
        .as_u64()
        .filter(|&v| v > 0)
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| ConfigError(format!("{path} must be a positive integer")))?;
    Ok(n)
}

fn require_usize(val: &Value, path: &str) -> Result<usize, ConfigError> {
    val.as_u64()
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| ConfigError(format!("{path} must be a non-negative integer")))
}

fn require_u64(val: &Value, path: &str) -> Result<u64, ConfigError> {
    val.as_u64()
        .ok_or_else(|| ConfigError(format!("{path} must be a non-negative integer")))
}

fn require_positive_f64(val: &Value, path: &str) -> Result<f64, ConfigError> {
    let n = val
        .as_f64()
        .filter(|v| v.is_finite() && *v > 0.0)
        .ok_or_else(|| ConfigError(format!("{path} must be a positive number")))?;
    Ok(n)
}

fn require_non_negative_f64(val: &Value, path: &str) -> Result<f64, ConfigError> {
    let n = val
        .as_f64()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .ok_or_else(|| ConfigError(format!("{path} must be a non-negative number")))?;
    Ok(n)
}

fn require_finite_f64(val: &Value, path: &str) -> Result<f64, ConfigError> {
    let n = val
        .as_f64()
        .filter(|v| v.is_finite())
        .ok_or_else(|| ConfigError(format!("{path} must be a finite number")))?;
    Ok(n)
}

fn validate_http_url(val: &Value, path: &str) -> Result<String, ConfigError> {
    let raw = val
        .as_str()
        .ok_or_else(|| ConfigError(format!("{path} must be a valid http:// or https:// URL")))?;
    if raw.trim().is_empty() {
        return Err(ConfigError(format!(
            "{path} must be a valid http:// or https:// URL"
        )));
    }
    crate::util::parse_http_url(raw).map_err(|e| {
        if e.contains("port must be between 1 and 65535") {
            ConfigError(format!("{path} port must be between 1 and 65535"))
        } else {
            ConfigError(format!("{path} must be a valid http:// or https:// URL"))
        }
    })?;
    Ok(raw.to_string())
}

fn parse_hhmm(s: &str, full_spec: &str) -> Result<u32, ConfigError> {
    let Some((h_str, m_str)) = s.split_once(':') else {
        return Err(ConfigError(format!(
            "display.dim {full_spec:?} must match HH:MM-HH:MM@LEVEL[:FLOOR] (e.g. 20:00-07:30@0.25)"
        )));
    };
    if !(1..=2).contains(&h_str.len())
        || m_str.len() != 2
        || !h_str.bytes().all(|b| b.is_ascii_digit())
        || !m_str.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(ConfigError(format!(
            "display.dim {full_spec:?} must match HH:MM-HH:MM@LEVEL[:FLOOR] (e.g. 20:00-07:30@0.25)"
        )));
    }
    let h: u32 = h_str
        .parse()
        .map_err(|_| ConfigError(format!("display.dim {full_spec:?} has an invalid clock time")))?;
    let m: u32 = m_str
        .parse()
        .map_err(|_| ConfigError(format!("display.dim {full_spec:?} has an invalid clock time")))?;
    if h > 23 || m > 59 {
        return Err(ConfigError(format!(
            "display.dim {full_spec:?} has an invalid clock time"
        )));
    }
    Ok(h * 60 + m)
}

fn validate_dim_spec(spec: &str) -> Result<(), ConfigError> {
    let invalid_fmt = || {
        ConfigError(format!(
            "display.dim {spec:?} must match HH:MM-HH:MM@LEVEL[:FLOOR] (e.g. 20:00-07:30@0.25)"
        ))
    };
    let Some((range_str, level_and_floor)) = spec.split_once('@') else {
        return Err(invalid_fmt());
    };
    let Some((start_str, end_str)) = range_str.split_once('-') else {
        return Err(invalid_fmt());
    };
    if end_str.contains('-') || level_and_floor.contains('@') {
        return Err(invalid_fmt());
    }
    let start_mins = parse_hhmm(start_str, spec)?;
    let end_mins = parse_hhmm(end_str, spec)?;

    let (level_str, floor_opt) = match level_and_floor.split_once(':') {
        Some((lvl, flr)) => {
            if flr.is_empty()
                || flr.len() > 3
                || !flr.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(invalid_fmt());
            }
            let floor: u32 = flr.parse().map_err(|_| invalid_fmt())?;
            (lvl, Some(floor))
        }
        None => (level_and_floor, None),
    };

    // Match `\d(?:\.\d+)?`
    let valid_level_syntax = match level_str.split_once('.') {
        Some((int_part, frac_part)) => {
            int_part.len() == 1
                && int_part.bytes().all(|b| b.is_ascii_digit())
                && !frac_part.is_empty()
                && frac_part.bytes().all(|b| b.is_ascii_digit())
        }
        None => level_str.len() == 1 && level_str.bytes().all(|b| b.is_ascii_digit()),
    };
    if !valid_level_syntax {
        return Err(invalid_fmt());
    }

    if let Some(floor) = floor_opt {
        if floor > 255 {
            return Err(ConfigError(format!(
                "display.dim floor {floor} must be 0 to 255"
            )));
        }
    }
    if start_mins == end_mins {
        return Err(ConfigError(format!(
            "display.dim {spec:?} starts and ends at the same minute"
        )));
    }
    let level: f64 = level_str.parse().map_err(|_| invalid_fmt())?;
    if !(level > 0.0 && level <= 1.0) {
        return Err(ConfigError(format!(
            "display.dim level {level} must be > 0 and <= 1"
        )));
    }
    Ok(())
}

/// Strictly validate a raw JSON `Value` against v1 + v2 cluster configuration schemas,
/// merging defaults and rejecting any unknown key with its exact dotted path.
pub fn validate_config_value(raw: &Value) -> Result<AppConfig, ConfigError> {
    let root = require_object(raw, "config")?;
    reject_unknown_keys(root, TOP_KEYS, "")?;

    let mut cfg = default_config();

    if let Some(v) = root.get("listen") {
        let listen = require_str(v, "listen")?;
        parse_listen(&listen).map_err(ConfigError)?;
        cfg.listen = listen;
    } else {
        parse_listen(&cfg.listen).map_err(ConfigError)?;
    }

    if let Some(v) = root.get("title") {
        cfg.title = require_str(v, "title")?;
    }
    if let Some(v) = root.get("api_key_env") {
        cfg.api_key_env = require_optional_nonempty_str(v, "api_key_env")?;
    }
    if let Some(v) = root.get("api_key_file") {
        cfg.api_key_file = require_optional_nonempty_str(v, "api_key_file")?;
    }
    if let Some(v) = root.get("read_timeout_s") {
        cfg.read_timeout_s = require_positive_f64(v, "read_timeout_s")?;
    }
    if let Some(v) = root.get("probe_ttl_s") {
        cfg.probe_ttl_s = require_positive_f64(v, "probe_ttl_s")?;
    }

    if let Some(v) = root.get("backends") {
        cfg.backends = validate_backends(v)?;
    }

    if let Some(v) = root.get("sticky") {
        let obj = require_object(v, "sticky")?;
        reject_unknown_keys(obj, STICKY_KEYS, "sticky")?;
        if let Some(ts) = obj.get("table_size") {
            cfg.sticky.table_size = require_positive_usize(ts, "sticky.table_size")?;
        }
        if let Some(f) = obj.get("file") {
            cfg.sticky.file = require_optional_nonempty_str(f, "sticky.file")?;
        }
    }

    if let Some(v) = root.get("request_log") {
        let obj = require_object(v, "request_log")?;
        reject_unknown_keys(obj, REQUEST_LOG_KEYS, "request_log")?;
        if let Some(p) = obj.get("path") {
            cfg.request_log.path = require_optional_nonempty_str(p, "request_log.path")?;
        }
        if let Some(mb) = obj.get("max_mb") {
            cfg.request_log.max_mb = require_positive_f64(mb, "request_log.max_mb")?;
        }
    }

    if let Some(v) = root.get("stats") {
        let obj = require_object(v, "stats")?;
        reject_unknown_keys(obj, STATS_KEYS, "stats")?;
        if let Some(en) = obj.get("enabled") {
            cfg.stats.enabled = require_bool(en, "stats.enabled")?;
        }
        if let Some(p) = obj.get("db_path") {
            cfg.stats.db_path = require_optional_nonempty_str(p, "stats.db_path")?;
        }
        if let Some(rate) = obj.get("electricity_usd_per_kwh") {
            cfg.stats.electricity_usd_per_kwh =
                require_non_negative_f64(rate, "stats.electricity_usd_per_kwh")?;
        }
    }

    if let Some(v) = root.get("feed") {
        let obj = require_object(v, "feed")?;
        reject_unknown_keys(obj, FEED_KEYS, "feed")?;
        if let Some(sz) = obj.get("size") {
            cfg.feed.size = require_positive_usize(sz, "feed.size")?;
        }
        if let Some(pt) = obj.get("prompt_tail_chars") {
            cfg.feed.prompt_tail_chars = require_positive_usize(pt, "feed.prompt_tail_chars")?;
        }
    }

    if let Some(v) = root.get("sampler") {
        let obj = require_object(v, "sampler")?;
        reject_unknown_keys(obj, SAMPLER_KEYS, "sampler")?;
        if let Some(iv) = obj.get("interval_s") {
            cfg.sampler.interval_s = require_positive_f64(iv, "sampler.interval_s")?;
        }
        if let Some(hist) = obj.get("history") {
            cfg.sampler.history = require_positive_usize(hist, "sampler.history")?;
        }
    }

    if let Some(v) = root.get("display") {
        validate_display(v, &mut cfg.display)?;
    }

    let cluster_raw = root.get("cluster");
    validate_cluster(cluster_raw, &cfg.backends, &mut cfg.cluster)?;

    if let Some(v) = root.get("sidecar") {
        validate_sidecar(v, &cfg.backends, &mut cfg.sidecar)?;
    }

    Ok(cfg)
}

fn validate_sidecar(
    val: &Value,
    backends: &[BackendConfig],
    sidecar: &mut SidecarConfig,
) -> Result<(), ConfigError> {
    let obj = require_object(val, "sidecar")?;
    reject_unknown_keys(obj, SIDECAR_KEYS, "sidecar")?;

    if let Some(v) = obj.get("enabled") {
        sidecar.enabled = require_bool(v, "sidecar.enabled")?;
    }
    if let Some(v) = obj.get("models") {
        let arr = v
            .as_array()
            .ok_or_else(|| ConfigError("sidecar.models must be a list of non-empty strings".to_string()))?;
        let mut models = Vec::with_capacity(arr.len());
        for item in arr {
            let s = item
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ConfigError("sidecar.models must be a list of non-empty strings".to_string())
                })?;
            models.push(s.to_string());
        }
        sidecar.models = models;
    }
    if let Some(v) = obj.get("primary_model") {
        sidecar.primary_model = require_str(v, "sidecar.primary_model")?;
    }
    if let Some(v) = obj.get("idle_reclaim_s") {
        sidecar.idle_reclaim_s = require_non_negative_f64(v, "sidecar.idle_reclaim_s")?;
    }
    if let Some(v) = obj.get("backends") {
        let map = require_object(v, "sidecar.backends")?;
        let known: HashSet<&str> = backends.iter().map(|b| b.name.as_str()).collect();
        let mut out = BTreeMap::new();
        for (name, url_val) in map {
            if !known.contains(name.as_str()) {
                return Err(ConfigError(format!(
                    "sidecar.backends.{name} does not match any configured backend"
                )));
            }
            let url = validate_http_url(url_val, &format!("sidecar.backends.{name}"))?;
            out.insert(name.clone(), url);
        }
        sidecar.backends = out;
    }
    if sidecar.enabled {
        if sidecar.models.is_empty() {
            return Err(ConfigError(
                "sidecar.models must not be empty when sidecar.enabled is true".to_string(),
            ));
        }
        if sidecar.primary_model.trim().is_empty() {
            return Err(ConfigError(
                "sidecar.primary_model must be non-empty when sidecar.enabled is true".to_string(),
            ));
        }
        if sidecar.backends.is_empty() {
            return Err(ConfigError(
                "sidecar.backends must not be empty when sidecar.enabled is true".to_string(),
            ));
        }
    }
    Ok(())
}

fn validate_backends(val: &Value) -> Result<Vec<BackendConfig>, ConfigError> {
    let arr = val
        .as_array()
        .ok_or_else(|| ConfigError("backends must be a non-empty list".to_string()))?;
    if arr.is_empty() {
        return Err(ConfigError("backends must be a non-empty list".to_string()));
    }

    let mut seen_names = HashSet::new();
    let mut out = Vec::with_capacity(arr.len());

    for (idx, item) in arr.iter().enumerate() {
        let path = format!("backends[{idx}]");
        let obj = require_object(item, &path)?;
        reject_unknown_keys(obj, BACKEND_KEYS, &path)?;

        let name = match obj.get("name") {
            Some(v) => require_nonempty_str(v, &format!("{path}.name"))?,
            None => return Err(ConfigError(format!("{path}.name must be a non-empty string"))),
        };
        if !seen_names.insert(name.clone()) {
            return Err(ConfigError(format!("duplicate backend name: {name:?}")));
        }

        let url = match obj.get("url") {
            Some(v) => validate_http_url(v, &format!("{path}.url"))?,
            None => {
                return Err(ConfigError(format!(
                    "{path}.url must be a valid http:// or https:// URL"
                )))
            }
        };

        let box_name = match obj.get("box") {
            Some(v) => require_str(v, &format!("{path}.box"))?,
            None => String::new(),
        };

        let mem_total_gb = match obj.get("mem_total_gb") {
            Some(v) if !v.is_null() => {
                Some(require_positive_f64(v, &format!("{path}.mem_total_gb"))?)
            }
            _ => None,
        };

        let chip = match obj.get("chip") {
            Some(v) if !v.is_null() => {
                Some(require_nonempty_str(v, &format!("{path}.chip"))?)
            }
            _ => None,
        };

        let cpu_cores = match obj.get("cpu_cores") {
            Some(v) if !v.is_null() => {
                let n = require_positive_usize(v, &format!("{path}.cpu_cores"))?;
                Some(u32::try_from(n).map_err(|_| ConfigError(format!("{path}.cpu_cores out of range")))?)
            }
            _ => None,
        };

        let gpu_cores = match obj.get("gpu_cores") {
            Some(v) if !v.is_null() => {
                let n = require_positive_usize(v, &format!("{path}.gpu_cores"))?;
                Some(u32::try_from(n).map_err(|_| ConfigError(format!("{path}.gpu_cores out of range")))?)
            }
            _ => None,
        };

        let cfg = BackendConfig {
            name,
            url,
            box_name,
            mem_total_gb,
            chip,
            cpu_cores,
            gpu_cores,
        };
        BackendSpec::from_config(&cfg).map_err(ConfigError)?;
        out.push(cfg);
    }

    Ok(out)
}

fn validate_display(val: &Value, display: &mut DisplayConfig) -> Result<(), ConfigError> {
    let obj = require_object(val, "display")?;
    reject_unknown_keys(obj, DISPLAY_KEYS, "display")?;

    if let Some(v) = obj.get("enabled") {
        display.enabled = require_bool(v, "display.enabled")?;
    }
    if let Some(v) = obj.get("nodes") {
        let arr = v
            .as_array()
            .ok_or_else(|| ConfigError("display.nodes must be a list of non-empty strings".to_string()))?;
        let mut nodes = Vec::with_capacity(arr.len());
        for item in arr {
            let s = item.as_str().filter(|s| !s.trim().is_empty()).ok_or_else(|| {
                ConfigError("display.nodes must be a list of non-empty strings".to_string())
            })?;
            nodes.push(s.to_string());
        }
        display.nodes = nodes;
    }
    if display.enabled && display.nodes.is_empty() {
        return Err(ConfigError(
            "display.nodes must not be empty when display.enabled is true".to_string(),
        ));
    }

    if let Some(v) = obj.get("layout") {
        let layout = require_str(v, "display.layout")?;
        if !VALID_LAYOUTS.contains(&layout.as_str()) {
            return Err(ConfigError(format!(
                "display.layout {layout:?} must be one of {VALID_LAYOUTS:?}"
            )));
        }
        display.layout = layout;
    }
    if let Some(v) = obj.get("rotate_s") {
        display.rotate_s = require_positive_f64(v, "display.rotate_s")?;
    }
    if let Some(v) = obj.get("ttl_s") {
        display.ttl_s = require_positive_f64(v, "display.ttl_s")?;
    }
    if let Some(v) = obj.get("ingest_key_file") {
        display.ingest_key_file =
            require_optional_nonempty_str(v, "display.ingest_key_file")?;
    }
    if let Some(v) = obj.get("state_file") {
        display.state_file = require_optional_nonempty_str(v, "display.state_file")?;
    }
    if let Some(v) = obj.get("dim") {
        if v.is_null() {
            display.dim = None;
        } else {
            let spec = v
                .as_str()
                .ok_or_else(|| ConfigError("display.dim must be a string or null".to_string()))?;
            validate_dim_spec(spec)?;
            display.dim = Some(spec.to_string());
        }
    }
    if let Some(v) = obj.get("tz") {
        let tz = require_nonempty_str(v, "display.tz")?;
        jiff::tz::TimeZone::get(&tz)
            .map_err(|_| ConfigError(format!("unknown timezone in display.tz: {tz:?}")))?;
        display.tz = tz;
    }

    if let Some(v) = obj.get("ha_dim") {
        if v.is_null() {
            display.ha_dim = None;
        } else {
            let h_obj = require_object(v, "display.ha_dim")?;
            reject_unknown_keys(h_obj, HA_DIM_KEYS, "display.ha_dim")?;

            let url = match h_obj.get("url") {
                Some(u) => require_nonempty_str(u, "display.ha_dim.url")?,
                None => {
                    return Err(ConfigError(
                        "display.ha_dim.url is required".to_string(),
                    ));
                }
            };
            let allow_insecure_http = match h_obj.get("allow_insecure_http") {
                Some(v) => require_bool(v, "display.ha_dim.allow_insecure_http")?,
                None => false,
            };
            parse_ws_url(&url, allow_insecure_http)
                .map_err(|e| ConfigError(format!("display.ha_dim.url: {e}")))?;

            let token_file = match h_obj.get("token_file") {
                Some(tf) => require_nonempty_str(tf, "display.ha_dim.token_file")?,
                None => {
                    return Err(ConfigError(
                        "display.ha_dim.token_file is required".to_string(),
                    ));
                }
            };

            let lights = match h_obj.get("lights") {
                Some(ls) => require_nonempty_str(ls, "display.ha_dim.lights")?,
                None => {
                    return Err(ConfigError(
                        "display.ha_dim.lights is required".to_string(),
                    ));
                }
            };

            let sun_entity = match h_obj.get("sun_entity") {
                Some(se) => require_optional_nonempty_str(se, "display.ha_dim.sun_entity")?,
                None => None,
            };

            build_template(&lights, sun_entity.as_deref())
                .map_err(|e| ConfigError(format!("display.ha_dim: {e}")))?;

            let level = match h_obj.get("level") {
                Some(lv) if !lv.is_null() => {
                    let lvl = require_positive_f64(lv, "display.ha_dim.level")?;
                    if lvl > 1.0 {
                        return Err(ConfigError(format!(
                            "display.ha_dim.level {lvl} must be > 0 and <= 1"
                        )));
                    }
                    Some(lvl)
                }
                _ => None,
            };

            let floor = match h_obj.get("floor") {
                Some(fl) if !fl.is_null() => {
                    let n = require_u64(fl, "display.ha_dim.floor")?;
                    if n > 255 {
                        return Err(ConfigError(format!(
                            "display.ha_dim.floor {n} must be 0 to 255"
                        )));
                    }
                    Some(n as u8)
                }
                _ => None,
            };

            let stale_s = match h_obj.get("stale_s") {
                Some(ss) => require_positive_f64(ss, "display.ha_dim.stale_s")?,
                None => DEFAULT_STALE_S,
            };

            if level.is_none() && display.dim.is_none() {
                return Err(ConfigError(
                    "display.ha_dim.level is required when display.dim is not set".to_string(),
                ));
            }

            display.ha_dim = Some(HaDimConfig {
                url,
                token_file,
                lights,
                sun_entity,
                level,
                floor,
                stale_s,
                allow_insecure_http,
            });
        }
    }

    if let Some(v) = obj.get("mirror") {
        let m_obj = require_object(v, "display.mirror")?;
        reject_unknown_keys(m_obj, MIRROR_KEYS, "display.mirror")?;
        if let Some(en) = m_obj.get("enabled") {
            display.mirror.enabled = require_bool(en, "display.mirror.enabled")?;
        }
        if let Some(u) = m_obj.get("url") {
            if u.is_null() {
                display.mirror.url = None;
            } else {
                display.mirror.url = Some(validate_http_url(u, "display.mirror.url")?);
            }
        }
        if let Some(kf) = m_obj.get("key_file") {
            display.mirror.key_file =
                require_optional_nonempty_str(kf, "display.mirror.key_file")?;
        }
    }
    if display.mirror.enabled && display.mirror.url.is_none() {
        return Err(ConfigError(
            "display.mirror.url is required when display.mirror.enabled is true".to_string(),
        ));
    }

    Ok(())
}

fn validate_cluster(
    raw_cluster: Option<&Value>,
    backends: &[BackendConfig],
    cluster: &mut ClusterConfig,
) -> Result<(), ConfigError> {
    let mut members_overridden = false;
    let mut leader_explicitly_set = false;

    if let Some(val) = raw_cluster {
        let obj = require_object(val, "cluster")?;
        reject_unknown_keys(obj, CLUSTER_KEYS, "cluster")?;

        if let Some(v) = obj.get("enabled") {
            cluster.enabled = require_bool(v, "cluster.enabled")?;
        }
        if let Some(v) = obj.get("layout_dir") {
            cluster.layout_dir = require_nonempty_str(v, "cluster.layout_dir")?;
        }
        if let Some(v) = obj.get("internal_key_file") {
            cluster.internal_key_file =
                require_optional_nonempty_str(v, "cluster.internal_key_file")?;
        }
        if let Some(v) = obj.get("cache_transfer_key_file") {
            cluster.cache_transfer_key_file =
                require_optional_nonempty_str(v, "cluster.cache_transfer_key_file")?;
        }
        if let Some(v) = obj.get("backend_api_key_file") {
            cluster.backend_api_key_file =
                require_optional_nonempty_str(v, "cluster.backend_api_key_file")?;
        }
        if let Some(v) = obj.get("members") {
            if !v.is_null() {
                members_overridden = true;
                let m_obj = require_object(v, "cluster.members")?;
                let mut members = BTreeMap::new();
                for (group, boxes_val) in m_obj {
                    if group.trim().is_empty() {
                        return Err(ConfigError(
                            "cluster.members keys must be non-empty strings".to_string(),
                        ));
                    }
                    let arr = boxes_val.as_array().ok_or_else(|| {
                        ConfigError(format!(
                            "cluster.members.{group} must be a non-empty list of strings"
                        ))
                    })?;
                    if arr.is_empty() {
                        return Err(ConfigError(format!(
                            "cluster.members.{group} must be a non-empty list of strings"
                        )));
                    }
                    let mut boxes = Vec::with_capacity(arr.len());
                    for (idx, b) in arr.iter().enumerate() {
                        boxes.push(require_nonempty_str(
                            b,
                            &format!("cluster.members.{group}[{idx}]"),
                        )?);
                    }
                    members.insert(group.clone(), boxes);
                }
                cluster.members = members;
            }
        }
        if let Some(v) = obj.get("node_addrs") {
            let n_obj = require_object(v, "cluster.node_addrs")?;
            let mut node_addrs = BTreeMap::new();
            for (box_name, addr_val) in n_obj {
                if box_name.trim().is_empty() {
                    return Err(ConfigError(
                        "cluster.node_addrs keys must be non-empty strings".to_string(),
                    ));
                }
                let addr =
                    require_nonempty_str(addr_val, &format!("cluster.node_addrs.{box_name}"))?;
                if addr.chars().any(char::is_whitespace) {
                    return Err(ConfigError(format!(
                        "cluster.node_addrs.{box_name} must not contain whitespace"
                    )));
                }
                node_addrs.insert(box_name.clone(), addr);
            }
            cluster.node_addrs = node_addrs;
        }
        if let Some(v) = obj.get("rdma_links") {
            if v.as_str() == Some("auto") {
                cluster.rdma_links = Vec::new();
            } else {
                let arr = v.as_array().ok_or_else(|| {
                    ConfigError("cluster.rdma_links must be a list or \"auto\"".to_string())
                })?;
                let mut links = Vec::with_capacity(arr.len());
                for (idx, item) in arr.iter().enumerate() {
                    let path = format!("cluster.rdma_links[{idx}]");
                    let l_obj = require_object(item, &path)?;
                    reject_unknown_keys(l_obj, RDMA_LINK_KEYS, &path)?;

                    let req_field = |key: &str| -> Result<String, ConfigError> {
                        match l_obj.get(key) {
                            Some(fv) => require_nonempty_str(fv, &format!("{path}.{key}")),
                            None => Err(ConfigError(format!(
                                "{path}.{key} must be a non-empty string"
                            ))),
                        }
                    };
                    let req_ip = |key: &str| -> Result<String, ConfigError> {
                        let s = req_field(key)?;
                        s.parse::<IpAddr>().map_err(|_| {
                            ConfigError(format!("{path}.{key} must be a valid IP address"))
                        })?;
                        Ok(s)
                    };

                    let preferred = match l_obj.get("preferred") {
                        Some(pv) => pv.as_bool().ok_or_else(|| {
                            ConfigError(format!("{path}.preferred must be a boolean"))
                        })?,
                        None => false,
                    };

                    links.push(RdmaLinkConfig {
                        a: req_field("a")?,
                        a_dev: req_field("a_dev")?,
                        a_ip: req_ip("a_ip")?,
                        b: req_field("b")?,
                        b_dev: req_field("b_dev")?,
                        b_ip: req_ip("b_ip")?,
                        preferred,
                    });
                }
                cluster.rdma_links = links;
            }
        }
        if let Some(v) = obj.get("window_ports") {
            let arr = v
                .as_array()
                .ok_or_else(|| ConfigError("cluster.window_ports must be a list".to_string()))?;
            let mut ports = Vec::with_capacity(arr.len());
            for (idx, pv) in arr.iter().enumerate() {
                let p = pv
                    .as_u64()
                    .filter(|&n| (1..=65535).contains(&n))
                    .map(|n| n as u16)
                    .ok_or_else(|| {
                        ConfigError(format!(
                            "cluster.window_ports[{idx}] must be an integer between 1 and 65535"
                        ))
                    })?;
                ports.push(p);
            }
            cluster.window_ports = ports;
        }
        if let Some(v) = obj.get("peer_fetch") {
            let pf = require_object(v, "cluster.peer_fetch")?;
            reject_unknown_keys(pf, PEER_FETCH_KEYS, "cluster.peer_fetch")?;
            if let Some(en) = pf.get("enabled") {
                cluster.peer_fetch.enabled = require_bool(en, "cluster.peer_fetch.enabled")?;
            }
            if let Some(tr) = pf.get("transport") {
                let s = require_str(tr, "cluster.peer_fetch.transport")?;
                cluster.peer_fetch.transport = match s.as_str() {
                    "auto" => TransportMode::Auto,
                    "rdma" => TransportMode::Rdma,
                    "relay" => TransportMode::Relay,
                    _ => {
                        return Err(ConfigError(format!(
                            "cluster.peer_fetch.transport {s:?} must be one of [\"auto\", \"rdma\", \"relay\"]"
                        )));
                    }
                };
            }
            if let Some(to) = pf.get("timeout_s") {
                cluster.peer_fetch.timeout_s =
                    require_positive_f64(to, "cluster.peer_fetch.timeout_s")?;
            }
            if let Some(og) = pf.get("offer_grace_ms") {
                cluster.peer_fetch.offer_grace_ms =
                    require_u64(og, "cluster.peer_fetch.offer_grace_ms")?;
            }
            if let Some(mbps) = pf.get("min_bytes_per_s") {
                cluster.peer_fetch.min_bytes_per_s =
                    require_u64(mbps, "cluster.peer_fetch.min_bytes_per_s")?;
            }
        }
        if let Some(v) = obj.get("mover") {
            let mv = require_object(v, "cluster.mover")?;
            reject_unknown_keys(mv, MOVER_KEYS, "cluster.mover")?;
            if let Some(en) = mv.get("enabled") {
                cluster.mover.enabled = require_bool(en, "cluster.mover.enabled")?;
            }
            if let Some(iv) = mv.get("interval_s") {
                cluster.mover.interval_s = require_positive_f64(iv, "cluster.mover.interval_s")?;
            }
            if let Some(mc) = mv.get("max_concurrent") {
                cluster.mover.max_concurrent =
                    require_positive_usize(mc, "cluster.mover.max_concurrent")?;
            }
        }
        if let Some(v) = obj.get("switcher") {
            let sw = require_object(v, "cluster.switcher")?;
            reject_unknown_keys(sw, SWITCHER_KEYS, "cluster.switcher")?;
            if let Some(en) = sw.get("enabled") {
                cluster.switcher.enabled = require_bool(en, "cluster.switcher.enabled")?;
            }
            if let Some(ld) = sw.get("leader") {
                leader_explicitly_set = true;
                cluster.switcher.leader =
                    require_optional_nonempty_str(ld, "cluster.switcher.leader")?;
            }
            if let Some(us) = sw.get("up_stable_s") {
                cluster.switcher.up_stable_s =
                    require_non_negative_f64(us, "cluster.switcher.up_stable_s")?;
            }
            if let Some(cs) = sw.get("calm_s") {
                cluster.switcher.calm_s =
                    require_non_negative_f64(cs, "cluster.switcher.calm_s")?;
            }
            if let Some(bs) = sw.get("backoff_s") {
                cluster.switcher.backoff_s =
                    require_non_negative_f64(bs, "cluster.switcher.backoff_s")?;
            }
            if let Some(hm) = sw.get("hold_max_s") {
                cluster.switcher.hold_max_s =
                    require_positive_f64(hm, "cluster.switcher.hold_max_s")?;
            }
            if let Some(dd) = sw.get("down_drain_s") {
                cluster.switcher.down_drain_s =
                    require_positive_f64(dd, "cluster.switcher.down_drain_s")?;
            }
            if let Some(rh) = sw.get("recover_hold_s") {
                cluster.switcher.recover_hold_s =
                    require_finite_f64(rh, "cluster.switcher.recover_hold_s")?;
            }
            if let Some(rhm) = sw.get("recover_hold_max") {
                cluster.switcher.recover_hold_max =
                    require_usize(rhm, "cluster.switcher.recover_hold_max")?;
            }
            if let Some(tfm) = sw.get("tp4_floor_mib") {
                cluster.switcher.tp4_floor_mib =
                    require_u64(tfm, "cluster.switcher.tp4_floor_mib")?;
            }
            if let Some(hs) = sw.get("hold_s") {
                cluster.switcher.hold_s =
                    require_non_negative_f64(hs, "cluster.switcher.hold_s")?;
            }
            if let Some(tfm) = sw.get("tp2_floor_mib") {
                cluster.switcher.tp2_floor_mib =
                    require_u64(tfm, "cluster.switcher.tp2_floor_mib")?;
            }
            if let Some(gv) = sw.get("groups") {
                cluster.switcher.groups = validate_switch_groups(gv, backends)?;
            }
        }
        if let Some(v) = obj.get("watchdog") {
            let wd = require_object(v, "cluster.watchdog")?;
            reject_unknown_keys(wd, WATCHDOG_KEYS, "cluster.watchdog")?;
            if let Some(en) = wd.get("enabled") {
                cluster.watchdog.enabled = require_bool(en, "cluster.watchdog.enabled")?;
            }
            if let Some(ps) = wd.get("poll_s") {
                cluster.watchdog.poll_s = require_positive_f64(ps, "cluster.watchdog.poll_s")?;
            }
            if let Some(ss) = wd.get("stall_s") {
                cluster.watchdog.stall_s = require_positive_f64(ss, "cluster.watchdog.stall_s")?;
            }
            if let Some(pss) = wd.get("prefill_stall_s") {
                cluster.watchdog.prefill_stall_s =
                    require_positive_f64(pss, "cluster.watchdog.prefill_stall_s")?;
            }
        }
    }

    if !members_overridden {
        cluster.members = default_members_from_backends(backends);
    }

    if cluster.switcher.recover_hold_s > 0.0
        && cluster.switcher.recover_hold_s < cluster.switcher.hold_max_s
    {
        return Err(ConfigError(format!(
            "cluster.switcher.recover_hold_s ({}) must be <= 0 or >= cluster.switcher.hold_max_s ({})",
            cluster.switcher.recover_hold_s, cluster.switcher.hold_max_s
        )));
    }

    let backend_names: HashSet<&str> = backends.iter().map(|b| b.name.as_str()).collect();
    if let Some(ref leader) = cluster.switcher.leader {
        if !backend_names.contains(leader.as_str()) {
            if leader_explicitly_set || cluster.switcher.enabled {
                return Err(ConfigError(format!(
                    "cluster.switcher.leader {leader:?} does not match any configured backend"
                )));
            }
            // Keep v1 configs with custom backend names valid when cluster/switcher is untouched.
            cluster.switcher.leader = None;
        }
    }

    Ok(())
}

fn validate_switch_coordinator(val: &Value, path: &str) -> Result<String, ConfigError> {
    let raw = require_nonempty_str(val, path)?;
    let valid = raw
        .rsplit_once(':')
        .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok_and(|p| p > 0));
    if !valid {
        return Err(ConfigError(format!("{path} must be host:port, got {raw:?}")));
    }
    Ok(raw)
}

fn validate_switch_group(
    name: &str,
    val: &Value,
    backend_names: &HashSet<&str>,
) -> Result<SwitchGroupConfig, ConfigError> {
    let path = format!("cluster.switcher.groups.{name}");
    if name.trim().is_empty() {
        return Err(ConfigError(
            "cluster.switcher.groups keys must be non-empty strings".to_string(),
        ));
    }
    if backend_names.contains(name) {
        return Err(ConfigError(format!(
            "{path} collides with a backend name; physical pins address backends"
        )));
    }
    let obj = require_object(val, &path)?;
    reject_unknown_keys(obj, SWITCH_GROUP_KEYS, &path)?;

    let members_path = format!("{path}.members");
    let arr = obj
        .get("members")
        .and_then(Value::as_array)
        .ok_or_else(|| ConfigError(format!("{members_path} must be a list of backend names")))?;
    let mut members: Vec<String> = Vec::with_capacity(arr.len());
    for (idx, m) in arr.iter().enumerate() {
        let member = require_nonempty_str(m, &format!("{members_path}[{idx}]"))?;
        if !backend_names.contains(member.as_str()) {
            return Err(ConfigError(format!(
                "{members_path}[{idx}] {member:?} does not match any configured backend"
            )));
        }
        if members.contains(&member) {
            return Err(ConfigError(format!(
                "{members_path} lists {member:?} more than once"
            )));
        }
        members.push(member);
    }
    if !SWITCH_GROUP_SIZES.contains(&members.len()) {
        return Err(ConfigError(format!(
            "{members_path} must have 2 or 4 members, got {}",
            members.len()
        )));
    }

    let coordinator = validate_switch_coordinator(
        obj.get("coordinator")
            .ok_or_else(|| ConfigError(format!("{path}.coordinator is required")))?,
        &format!("{path}.coordinator"),
    )?;
    Ok(SwitchGroupConfig {
        members,
        coordinator,
    })
}

/// Fixed TP groups: each member a configured backend, sizes 2 or 4, pairs disjoint, one size-4 group at most.
fn validate_switch_groups(
    val: &Value,
    backends: &[BackendConfig],
) -> Result<Option<BTreeMap<String, SwitchGroupConfig>>, ConfigError> {
    if val.is_null() {
        return Ok(None);
    }
    let obj = require_object(val, "cluster.switcher.groups")?;
    if obj.is_empty() {
        return Err(ConfigError(
            "cluster.switcher.groups must define at least one group (omit it for 2-state switching)"
                .to_string(),
        ));
    }
    let backend_names: HashSet<&str> = backends.iter().map(|b| b.name.as_str()).collect();
    let mut groups = BTreeMap::new();
    for (name, gv) in obj {
        groups.insert(name.clone(), validate_switch_group(name, gv, &backend_names)?);
    }

    let mut paired: HashMap<&str, &str> = HashMap::new();
    let mut wide: Option<&str> = None;
    for (name, g) in &groups {
        if g.members.len() == 4 {
            if let Some(other) = wide.replace(name) {
                return Err(ConfigError(format!(
                    "cluster.switcher.groups allows one 4-member group, got {other:?} and {name:?}"
                )));
            }
            continue;
        }
        for m in &g.members {
            if let Some(other) = paired.insert(m, name) {
                return Err(ConfigError(format!(
                    "cluster.switcher.groups pairs {other:?} and {name:?} both contain {m:?}"
                )));
            }
        }
    }
    for (name, g) in &groups {
        if !WIRE_SWITCH_GROUPS.contains(&(name.as_str(), g.members.len())) {
            return Err(ConfigError(format!(
                "cluster.switcher.groups.{name} with {} members is not a group the model server \
                 forms: it accepts P12 and P34 with 2 members and T4 with 4",
                g.members.len()
            )));
        }
    }
    Ok(Some(groups))
}

/// Load and strictly validate a JSON config file from `path` (expanding leading `~`).
pub fn load_config(path: &Path) -> Result<AppConfig, ConfigError> {
    let expanded = match path.to_str() {
        Some(s) => expand_tilde(s),
        None => path.to_path_buf(),
    };
    let text = fs::read_to_string(&expanded)
        .map_err(|e| ConfigError(format!("cannot read config file {path:?}: {e}")))?;
    let raw: Value = serde_json::from_str(&text)
        .map_err(|e| ConfigError(format!("invalid JSON in config file {path:?}: {e}")))?;
    validate_config_value(&raw)
}

/// Resolve the router API key from `api_key_env` (if non-empty), else `api_key_file`, else `None`.
pub fn resolve_api_key(cfg: &AppConfig) -> Result<Option<String>, ConfigError> {
    resolve_api_key_with_env(cfg, |name| std::env::var(name).ok())
}

/// Resolve the router API key using a caller-supplied environment lookup function.
pub fn resolve_api_key_with_env<F>(
    cfg: &AppConfig,
    lookup_env: F,
) -> Result<Option<String>, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(ref env_name) = cfg.api_key_env {
        if let Some(val) = lookup_env(env_name) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Ok(Some(trimmed.to_string()));
            }
        }
    }
    if let Some(ref key_file) = cfg.api_key_file {
        let val = read_secret_file(Some(key_file.as_str()))
            .map_err(|e| ConfigError(format!("cannot read api_key_file {key_file:?}: {e}")))?;
        return Ok(val.filter(|s| !s.is_empty()));
    }
    Ok(None)
}

/// Resolve and validate `cluster.cache_transfer_key_file` (trimmed UTF-8 secret, failing if unreadable or empty).
pub fn resolve_cache_transfer_key(cfg: &AppConfig) -> Result<Option<String>, ConfigError> {
    resolve_optional_cluster_key_file(
        cfg.cluster.cache_transfer_key_file.as_deref(),
        "cluster.cache_transfer_key_file",
    )
}

/// Resolve and validate `cluster.backend_api_key_file` (trimmed UTF-8 backend serving credential, failing if unreadable or empty).
pub fn resolve_backend_api_key(cfg: &AppConfig) -> Result<Option<String>, ConfigError> {
    resolve_optional_cluster_key_file(
        cfg.cluster.backend_api_key_file.as_deref(),
        "cluster.backend_api_key_file",
    )
}

fn resolve_optional_cluster_key_file(
    key_file: Option<&str>,
    field: &str,
) -> Result<Option<String>, ConfigError> {
    let Some(key_file) = key_file else {
        return Ok(None);
    };
    let val = read_secret_file(Some(key_file))
        .map_err(|e| ConfigError(format!("cannot read {field} {key_file:?}: {e}")))?;
    match val.filter(|s| !s.is_empty()) {
        Some(secret) => Ok(Some(secret)),
        None => Err(ConfigError(format!("{field} {key_file:?} is empty"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;
    use tempfile::TempDir;

    fn repo_example_config_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("examples")
            .join("router.json")
    }

    #[test]
    fn test_default_config_matches_plan_verbatim() {
        let cfg = default_config();
        assert_eq!(cfg.listen, "0.0.0.0:11234");
        assert_eq!(cfg.title, "mlx-router");
        assert_eq!(cfg.api_key_env.as_deref(), Some("MLX_ROUTER_API_KEY"));
        assert_eq!(cfg.api_key_file, None);
        assert_eq!(cfg.read_timeout_s, 3600.0);
        assert_eq!(cfg.probe_ttl_s, 3.0);
        assert_eq!(cfg.backends.len(), 1);
        assert_eq!(cfg.backends[0].name, "S1");
        assert_eq!(cfg.backends[0].url, "http://127.0.0.1:11311");
        assert_eq!(cfg.backends[0].box_name, "");
        assert_eq!(cfg.backends[0].mem_total_gb, None);
        assert_eq!(cfg.sticky.table_size, 4096);
        assert_eq!(cfg.sticky.file, None);
        assert_eq!(cfg.request_log.path, None);
        assert_eq!(cfg.request_log.max_mb, 256.0);
        assert_eq!(cfg.feed.size, 1000);
        assert_eq!(cfg.feed.prompt_tail_chars, 500);
        assert_eq!(cfg.sampler.interval_s, 1.0);
        assert_eq!(cfg.sampler.history, 300);
        assert!(!cfg.display.enabled);
        assert_eq!(cfg.display.nodes, vec!["studio1", "studio2"]);
        assert_eq!(cfg.display.layout, "auto");
        assert_eq!(cfg.display.rotate_s, 15.0);
        assert_eq!(cfg.display.ttl_s, 10.0);
        assert_eq!(cfg.display.tz, "UTC");
        assert!(!cfg.display.mirror.enabled);

        assert!(!cfg.cluster.enabled);
        assert_eq!(cfg.cluster.layout_dir, "~/bench/layout");
        assert_eq!(cfg.cluster.internal_key_file, None);
        assert_eq!(cfg.cluster.cache_transfer_key_file, None);
        assert!(cfg.cluster.members.is_empty());
        assert_eq!(cfg.cluster.rdma_links.len(), 6);
        assert_eq!(cfg.cluster.window_ports, vec![11321, 11322, 11323, 11324]);
        assert!(cfg.cluster.peer_fetch.enabled);
        assert_eq!(cfg.cluster.peer_fetch.transport, TransportMode::Auto);
        assert_eq!(cfg.cluster.peer_fetch.timeout_s, 30.0);
        assert_eq!(cfg.cluster.peer_fetch.offer_grace_ms, 5000);
        assert_eq!(cfg.cluster.peer_fetch.min_bytes_per_s, 50_000_000);
        assert!(cfg.cluster.mover.enabled);
        assert_eq!(cfg.cluster.mover.interval_s, 2.0);
        assert_eq!(cfg.cluster.mover.max_concurrent, 1);
        assert!(!cfg.cluster.switcher.enabled);
        assert_eq!(cfg.cluster.switcher.leader.as_deref(), Some("S1"));
        assert_eq!(cfg.cluster.switcher.hold_max_s, 4.5);
        assert_eq!(cfg.cluster.switcher.down_drain_s, 60.0);
        assert_eq!(cfg.cluster.switcher.recover_hold_s, 120.0);
        assert_eq!(cfg.cluster.switcher.recover_hold_max, 32);
        assert_eq!(cfg.cluster.switcher.tp4_floor_mib, 16384);
        assert_eq!(cfg.cluster.switcher.hold_s, 30.0);
        assert_eq!(cfg.cluster.switcher.tp2_floor_mib, 16384);
        assert_eq!(cfg.cluster.switcher.groups, None);
        assert!(cfg.cluster.watchdog.enabled);
        assert_eq!(cfg.cluster.watchdog.poll_s, 5.0);
        assert_eq!(cfg.cluster.watchdog.stall_s, 120.0);
        assert_eq!(cfg.cluster.watchdog.prefill_stall_s, 300.0);
    }

    #[test]
    fn test_validate_empty_object_equals_default_config() {
        let cfg = validate_config_value(&json!({})).unwrap();
        assert_eq!(cfg, default_config());
    }

    #[test]
    fn test_load_example_router_json() {
        let cfg = load_config(&repo_example_config_path()).unwrap();
        assert_eq!(cfg.title, "MLX Cluster");
        assert_eq!(cfg.backends.len(), 2);
        assert_eq!(cfg.backends[0].name, "N1");
        assert_eq!(cfg.backends[0].box_name, "node1");
        assert_eq!(cfg.backends[0].mem_total_gb, None);
        assert_eq!(cfg.backends[0].chip, None);
        assert_eq!(cfg.backends[1].name, "N2");
        assert_eq!(cfg.backends[1].box_name, "node2");
        assert!(cfg.display.enabled);
        assert_eq!(cfg.display.dim.as_deref(), Some("20:00-07:30@0.25"));
        assert_eq!(cfg.display.tz, "America/New_York");
        assert_eq!(
            cfg.cluster.members.get("N1"),
            Some(&vec!["node1".to_string()])
        );
        assert_eq!(
            cfg.cluster.members.get("N2"),
            Some(&vec!["node2".to_string()])
        );
    }

    #[test]
    fn test_unknown_keys_rejected_with_exact_dotted_paths() {
        let cases = [
            (json!({"foo": 1}), "unknown config key: foo"),
            (json!({"sticky": {"extra": 1}}), "unknown config key: sticky.extra"),
            (
                json!({"request_log": {"extra": 1}}),
                "unknown config key: request_log.extra",
            ),
            (json!({"feed": {"extra": 1}}), "unknown config key: feed.extra"),
            (
                json!({"sampler": {"extra": 1}}),
                "unknown config key: sampler.extra",
            ),
            (
                json!({"display": {"extra": 1}}),
                "unknown config key: display.extra",
            ),
            (
                json!({"display": {"mirror": {"foo": 1}}}),
                "unknown config key: display.mirror.foo",
            ),
            (
                json!({"backends": [{"name": "S1", "url": "http://127.0.0.1:11311", "extra": 1}]}),
                "unknown config key: backends[0].extra",
            ),
            (
                json!({"cluster": {"bogus": true}}),
                "unknown config key: cluster.bogus",
            ),
            (
                json!({"cluster": {"peer_fetch": {"bogus": 1}}}),
                "unknown config key: cluster.peer_fetch.bogus",
            ),
            (
                json!({"cluster": {"mover": {"bogus": 1}}}),
                "unknown config key: cluster.mover.bogus",
            ),
            (
                json!({"cluster": {"switcher": {"bogus": 1}}}),
                "unknown config key: cluster.switcher.bogus",
            ),
            (
                json!({"cluster": {"watchdog": {"bogus": 1}}}),
                "unknown config key: cluster.watchdog.bogus",
            ),
            (
                json!({"cluster": {"rdma_links": [{"a": "s1", "a_dev": "d1", "a_ip": "10.0.0.1", "b": "s2", "b_dev": "d2", "b_ip": "10.0.0.2", "extra": 1}]}}),
                "unknown config key: cluster.rdma_links[0].extra",
            ),
        ];

        for (raw, expected) in cases {
            let err = validate_config_value(&raw).unwrap_err();
            assert_eq!(err.0, expected, "raw={raw}");
        }
    }

    #[test]
    fn test_backends_validation_and_v1_compat() {
        assert!(validate_config_value(&json!({"backends": []})).is_err());
        assert!(validate_config_value(&json!({
            "backends": [
                {"name": "S1", "url": "http://127.0.0.1:11311"},
                {"name": "S1", "url": "http://127.0.0.1:11312"}
            ]
        }))
        .is_err());

        for bad_url in [
            "ftp://127.0.0.1:1234",
            "127.0.0.1:1234",
            "http://",
            "http://host:notaport",
            "http://127.0.0.1:0",
        ] {
            assert!(
                validate_config_value(&json!({
                    "backends": [{"name": "S1", "url": bad_url}]
                }))
                .is_err(),
                "expected error for url {bad_url:?}"
            );
        }

        // Custom backend name without cluster config remains valid (v1 backwards compatibility)
        let cfg = validate_config_value(&json!({
            "backends": [{"name": "alpha", "url": "https://studio1.local:8443"}]
        }))
        .unwrap();
        assert_eq!(cfg.backends[0].box_name, "");
        assert_eq!(cfg.backends[0].mem_total_gb, None);
        assert!(cfg.cluster.members.is_empty());
        assert_eq!(cfg.cluster.switcher.leader, None);

        assert!(validate_config_value(&json!({
            "backends": [{"name": "S1", "url": "http://127.0.0.1:11311", "mem_total_gb": 0}]
        }))
        .is_err());
    }

    #[test]
    fn test_display_dim_tz_and_mirror_validation() {
        for layout in VALID_LAYOUTS {
            let cfg = validate_config_value(&json!({"display": {"layout": layout}})).unwrap();
            assert_eq!(cfg.display.layout, *layout);
        }
        assert!(validate_config_value(&json!({"display": {"layout": "grid"}})).is_err());

        assert!(
            validate_config_value(&json!({"display": {"enabled": true, "nodes": []}})).is_err()
        );
        let cfg_disabled =
            validate_config_value(&json!({"display": {"enabled": false, "nodes": []}})).unwrap();
        assert!(cfg_disabled.display.nodes.is_empty());

        for good_dim in [
            Value::Null,
            json!("20:00-07:30@0.25"),
            json!("00:00-23:59@1.0:40"),
            json!("9:00-17:00@0.5:0"),
            json!("09:00-17:00@1:255"),
        ] {
            assert!(
                validate_config_value(&json!({"display": {"dim": good_dim}})).is_ok(),
                "expected ok for dim {good_dim}"
            );
        }

        for bad_dim in [
            "bad",
            "24:00-07:30@0.25",
            "20:60-07:30@0.25",
            "07:30-07:30@0.25",
            "20:00-07:30@0",
            "20:00-07:30@1.5",
            "20:00-07:30@.5",
            "20:00-07:30@0.25:256",
            "20:00-07:30@0.25:",
        ] {
            assert!(
                validate_config_value(&json!({"display": {"dim": bad_dim}})).is_err(),
                "expected error for dim {bad_dim:?}"
            );
        }

        assert!(
            validate_config_value(&json!({"display": {"tz": "America/New_York"}})).is_ok()
        );
        assert!(
            validate_config_value(&json!({"display": {"tz": "Mars/Olympus_Mons"}})).is_err()
        );

        assert!(validate_config_value(&json!({
            "display": {"mirror": {"enabled": true, "url": null}}
        }))
        .is_err());
        assert!(validate_config_value(&json!({
            "display": {"mirror": {"enabled": true, "url": "not-a-url"}}
        }))
        .is_err());
        assert!(validate_config_value(&json!({
            "display": {"mirror": {"enabled": true, "url": "http://127.0.0.1:18100"}}
        }))
        .is_ok());
    }

    #[test]
    fn test_cluster_validation_and_invariants() {
        // Transport modes
        for (s, expected) in [
            ("auto", TransportMode::Auto),
            ("rdma", TransportMode::Rdma),
            ("relay", TransportMode::Relay),
        ] {
            let cfg = validate_config_value(&json!({
                "cluster": {"peer_fetch": {"transport": s}}
            }))
            .unwrap();
            assert_eq!(cfg.cluster.peer_fetch.transport, expected);
        }
        assert!(validate_config_value(&json!({
            "cluster": {"peer_fetch": {"transport": "direct_http"}}
        }))
        .is_err());

        // members default from backends vs explicit null vs explicit override
        let cfg_auto = validate_config_value(&json!({
            "backends": [
                {"name": "B1", "url": "http://127.0.0.1:11311", "box": "box1"},
                {"name": "B2", "url": "http://127.0.0.1:11312", "box": ""}
            ],
            "cluster": {"members": null}
        }))
        .unwrap();
        assert_eq!(cfg_auto.cluster.members.len(), 1);
        assert_eq!(
            cfg_auto.cluster.members.get("B1"),
            Some(&vec!["box1".to_string()])
        );

        let cfg_override = validate_config_value(&json!({
            "cluster": {"members": {"S1": ["studio1", "studio2", "studio3", "studio4"]}}
        }))
        .unwrap();
        assert_eq!(cfg_override.cluster.members["S1"].len(), 4);

        // rdma_links validation
        assert!(validate_config_value(&json!({
            "cluster": {"rdma_links": [{"a": "", "a_dev": "d1", "a_ip": "10.0.0.1", "b": "s2", "b_dev": "d2", "b_ip": "10.0.0.2"}]}
        }))
        .is_err());
        assert!(validate_config_value(&json!({
            "cluster": {"rdma_links": [{"a": "s1", "a_dev": "d1", "a_ip": "not-an-ip", "b": "s2", "b_dev": "d2", "b_ip": "10.0.0.2"}]}
        }))
        .is_err());
        assert!(validate_config_value(&json!({
            "cluster": {"rdma_links": [{"a": "s1", "a_dev": "d1", "a_ip": "10.0.0.1", "b": "s2", "b_dev": "d2", "b_ip": "10.0.0.2", "preferred": "yes"}]}
        }))
        .is_err());
        let cfg_pref = validate_config_value(&json!({
            "cluster": {"rdma_links": [
                {"a": "s1", "a_dev": "d1", "a_ip": "10.254.12.1", "b": "s2", "b_dev": "d2", "b_ip": "10.254.12.2"},
                {"a": "s1", "a_dev": "d5", "a_ip": "10.254.112.1", "b": "s2", "b_dev": "d5", "b_ip": "10.254.112.2", "preferred": true}
            ]}
        }))
        .unwrap();
        assert_eq!(cfg_pref.cluster.rdma_links.len(), 2);
        assert!(!cfg_pref.cluster.rdma_links[0].preferred);
        assert!(cfg_pref.cluster.rdma_links[1].preferred);
        let cfg_auto = validate_config_value(&json!({
            "cluster": {"rdma_links": "auto"}
        }))
        .unwrap();
        assert!(cfg_auto.cluster.rdma_links.is_empty());
        assert!(validate_config_value(&json!({
            "cluster": {"rdma_links": "manual"}
        }))
        .is_err());

        // recover_hold_s invariant: <= 0.0 || >= hold_max_s
        assert!(validate_config_value(&json!({
            "cluster": {"switcher": {"hold_max_s": 4.5, "recover_hold_s": 0.0}}
        }))
        .is_ok());
        assert!(validate_config_value(&json!({
            "cluster": {"switcher": {"hold_max_s": 4.5, "recover_hold_s": -1.0}}
        }))
        .is_ok());
        assert!(validate_config_value(&json!({
            "cluster": {"switcher": {"hold_max_s": 4.5, "recover_hold_s": 4.5}}
        }))
        .is_ok());
        assert!(validate_config_value(&json!({
            "cluster": {"switcher": {"hold_max_s": 4.5, "recover_hold_s": 2.0}}
        }))
        .is_err());

        // switcher.leader must match configured backend when set or switcher enabled
        assert!(validate_config_value(&json!({
            "cluster": {"switcher": {"leader": "missing"}}
        }))
        .is_err());
        assert!(validate_config_value(&json!({
            "backends": [{"name": "alpha", "url": "http://127.0.0.1:11311"}],
            "cluster": {"enabled": true, "switcher": {"enabled": true}}
        }))
        .is_err());
        assert!(validate_config_value(&json!({
            "cluster": {"switcher": {"leader": null}}
        }))
        .is_ok());
    }

    fn four_backends() -> Value {
        json!([
            {"name": "S1", "url": "http://127.0.0.1:11311"},
            {"name": "S2", "url": "http://127.0.0.1:11312"},
            {"name": "S3", "url": "http://127.0.0.1:11313"},
            {"name": "S4", "url": "http://127.0.0.1:11314"},
        ])
    }

    fn groups_cfg(groups: Value) -> Value {
        json!({"backends": four_backends(), "cluster": {"switcher": {"groups": groups}}})
    }

    #[test]
    fn test_switch_groups_parse_in_rank_order_with_defaults() {
        let cfg = validate_config_value(&json!({
            "backends": four_backends(),
            "cluster": {"switcher": {
                "hold_s": 12.5,
                "tp2_floor_mib": 8192,
                "groups": {
                    "T4":  {"members": ["S1", "S2", "S3", "S4"], "coordinator": "0.0.0.0:11440"},
                    "P12": {"members": ["S1", "S2"], "coordinator": "10.254.12.1:11442"},
                    "P34": {"members": ["S3", "S4"], "coordinator": "10.254.34.3:11444"},
                },
            }},
        }))
        .unwrap();
        let sw = &cfg.cluster.switcher;
        assert_eq!(sw.hold_s, 12.5);
        assert_eq!(sw.tp2_floor_mib, 8192);
        let groups = sw.groups.as_ref().unwrap();
        assert_eq!(
            groups.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["P12", "P34", "T4"]
        );
        assert_eq!(groups["P34"].members, vec!["S3", "S4"]);
        assert_eq!(groups["P34"].coordinator, "10.254.34.3:11444");
        assert_eq!(groups["T4"].members, vec!["S1", "S2", "S3", "S4"]);

        // A config written before groups existed still deserializes: the new fields default.
        let mut raw = serde_json::to_value(&default_config().cluster.switcher).unwrap();
        for k in ["hold_s", "tp2_floor_mib", "groups"] {
            raw.as_object_mut().unwrap().remove(k);
        }
        let old: SwitcherConfig = serde_json::from_value(raw).unwrap();
        assert_eq!(old, default_config().cluster.switcher);

        let explicit_null = validate_config_value(&groups_cfg(Value::Null)).unwrap();
        assert_eq!(explicit_null.cluster.switcher.groups, None);
    }

    #[test]
    fn test_switch_groups_reject_invalid_definitions() {
        let pair = |members: Value| json!({"P": {"members": members, "coordinator": "10.0.0.1:11442"}});
        for (bad, needle) in [
            (pair(json!(["S1", "S9"])), "does not match any configured backend"),
            (pair(json!(["S1", "S1"])), "more than once"),
            (pair(json!(["S1"])), "must have 2 or 4 members"),
            (pair(json!(["S1", "S2", "S3"])), "must have 2 or 4 members"),
            (pair(json!("S1,S2")), "must be a list of backend names"),
            (json!({"P": {"members": ["S1", "S2"]}}), "coordinator is required"),
            (json!({"P": {"members": ["S1", "S2"], "coordinator": ""}}), "non-empty string"),
            (json!({"P": {"members": ["S1", "S2"], "coordinator": "10.0.0.1"}}), "must be host:port"),
            (json!({"P": {"members": ["S1", "S2"], "coordinator": "10.0.0.1:0"}}), "must be host:port"),
            (
                json!({"P": {"members": ["S1", "S2"], "coordinator": "10.0.0.1:1", "rank": 0}}),
                "unknown config key: cluster.switcher.groups.P.rank",
            ),
            (
                json!({"S1": {"members": ["S1", "S2"], "coordinator": "10.0.0.1:1"}}),
                "collides with a backend name",
            ),
            (
                json!({
                    "A": {"members": ["S1", "S2"], "coordinator": "10.0.0.1:1"},
                    "B": {"members": ["S2", "S3"], "coordinator": "10.0.0.2:1"},
                }),
                "both contain \"S2\"",
            ),
            (
                json!({
                    "A": {"members": ["S1", "S2", "S3", "S4"], "coordinator": "10.0.0.1:1"},
                    "B": {"members": ["S4", "S3", "S2", "S1"], "coordinator": "10.0.0.2:1"},
                }),
                "allows one 4-member group",
            ),
            (pair(json!(["S1", "S2"])), "is not a group the model server forms"),
            (
                json!({"P12": {"members": ["S1", "S2", "S3", "S4"], "coordinator": "10.0.0.1:1"}}),
                "cluster.switcher.groups.P12 with 4 members is not a group the model server forms",
            ),
            (
                json!({"T4": {"members": ["S1", "S2"], "coordinator": "10.0.0.1:1"}}),
                "cluster.switcher.groups.T4 with 2 members is not a group the model server forms",
            ),
            (json!({}), "must define at least one group"),
            (json!(["P12"]), "must be a JSON object"),
        ] {
            let err = validate_config_value(&groups_cfg(bad.clone())).unwrap_err();
            assert!(err.0.contains(needle), "{bad}: expected {needle:?} in {:?}", err.0);
        }
        assert!(validate_config_value(&json!({
            "backends": four_backends(),
            "cluster": {"switcher": {"hold_s": -1}},
        }))
        .is_err());
    }

    #[test]
    fn test_numeric_and_load_errors() {
        for bad in [
            json!({"read_timeout_s": 0}),
            json!({"read_timeout_s": true}),
            json!({"probe_ttl_s": -1}),
            json!({"sticky": {"table_size": 0}}),
            json!({"sticky": {"table_size": 1.5}}),
            json!({"request_log": {"max_mb": 0}}),
            json!({"feed": {"size": 0}}),
            json!({"feed": {"prompt_tail_chars": 0}}),
            json!({"sampler": {"interval_s": 0}}),
            json!({"sampler": {"history": 0}}),
            json!({"display": {"rotate_s": 0}}),
            json!({"display": {"ttl_s": -5}}),
            json!({"display": {"enabled": "yes"}}),
            json!({"display": {"nodes": "studio1"}}),
            json!({"cluster": {"window_ports": [0]}}),
            json!({"cluster": {"mover": {"max_concurrent": 0}}}),
        ] {
            assert!(validate_config_value(&bad).is_err(), "expected err for {bad}");
        }

        let tmp = TempDir::new().unwrap();
        assert!(load_config(&tmp.path().join("missing.json")).is_err());

        let bad_json = tmp.path().join("bad.json");
        fs::write(&bad_json, "{bad").unwrap();
        assert!(load_config(&bad_json).is_err());

        let not_obj = tmp.path().join("list.json");
        fs::write(&not_obj, "[]").unwrap();
        assert!(load_config(&not_obj).is_err());
    }

    #[test]
    fn test_resolve_api_key_with_env_and_file() {
        let tmp = TempDir::new().unwrap();
        let key_file = tmp.path().join("api.key");
        fs::write(&key_file, "  file-secret-value \n").unwrap();

        let cfg = validate_config_value(&json!({
            "api_key_env": "TEST_ROUTER_KEY",
            "api_key_file": key_file.to_str().unwrap()
        }))
        .unwrap();

        let mut env_present = HashMap::new();
        env_present.insert("TEST_ROUTER_KEY".to_string(), " env-secret-value ".to_string());
        assert_eq!(
            resolve_api_key_with_env(&cfg, |k| env_present.get(k).cloned()).unwrap(),
            Some("env-secret-value".to_string())
        );

        let mut env_empty = HashMap::new();
        env_empty.insert("TEST_ROUTER_KEY".to_string(), "   ".to_string());
        assert_eq!(
            resolve_api_key_with_env(&cfg, |k| env_empty.get(k).cloned()).unwrap(),
            Some("file-secret-value".to_string())
        );

        assert_eq!(
            resolve_api_key_with_env(&cfg, |_| None).unwrap(),
            Some("file-secret-value".to_string())
        );

        // Missing file error does not leak any secret
        let bad_cfg = validate_config_value(&json!({
            "api_key_env": "TEST_ROUTER_KEY",
            "api_key_file": tmp.path().join("nonexistent.key").to_str().unwrap()
        }))
        .unwrap();
        let err = resolve_api_key_with_env(&bad_cfg, |_| None).unwrap_err();
        assert!(err.0.contains("cannot read api_key_file"));

        let none_cfg = validate_config_value(&json!({
            "api_key_env": "TEST_ROUTER_KEY",
            "api_key_file": null
        }))
        .unwrap();
        assert_eq!(
            resolve_api_key_with_env(&none_cfg, |_| None).unwrap(),
            None
        );
    }

    #[test]
    fn test_cli_args_parsing() {
        let args = CliArgs::try_parse_from(["mlx-router", "-c", "examples/router.json", "--check"])
            .unwrap();
        assert_eq!(args.config, Some(PathBuf::from("examples/router.json")));
        assert!(args.check);
        assert!(!args.version);

        let args_ver = CliArgs::try_parse_from(["mlx-router", "--version"]).unwrap();
        assert!(args_ver.version);
        assert!(!args_ver.check);
        assert_eq!(args_ver.config, None);

        let args_long =
            CliArgs::try_parse_from(["mlx-router", "--config", "/etc/router.json"]).unwrap();
        assert_eq!(args_long.config, Some(PathBuf::from("/etc/router.json")));

        let args_eq =
            CliArgs::try_parse_from(["mlx-router", "--config=/etc/a.json", "-V"]).unwrap();
        assert_eq!(args_eq.config, Some(PathBuf::from("/etc/a.json")));
        assert!(args_eq.version);

        assert!(CliArgs::try_parse_from(["mlx-router", "--unknown"]).is_err());
        assert!(CliArgs::try_parse_from(["mlx-router", "-c"]).is_err());
    }

    #[test]
    fn test_resolve_cache_transfer_key_validates_file() {
        let dir = TempDir::new().unwrap();
        let key_path = dir.path().join("ct.key");
        fs::write(&key_path, "  ct-secret-123 \n").unwrap();

        let cfg = validate_config_value(&json!({
            "backends": [{"name": "S1", "url": "http://127.0.0.1:11311"}],
            "cluster": {
                "cache_transfer_key_file": key_path.to_str().unwrap()
            }
        }))
        .unwrap();
        assert_eq!(
            resolve_cache_transfer_key(&cfg).unwrap(),
            Some("ct-secret-123".to_string())
        );

        let empty_path = dir.path().join("empty.key");
        fs::write(&empty_path, "   \n").unwrap();
        let empty_cfg = validate_config_value(&json!({
            "backends": [{"name": "S1", "url": "http://127.0.0.1:11311"}],
            "cluster": {
                "cache_transfer_key_file": empty_path.to_str().unwrap()
            }
        }))
        .unwrap();
        assert!(resolve_cache_transfer_key(&empty_cfg).is_err());

        let missing_cfg = validate_config_value(&json!({
            "backends": [{"name": "S1", "url": "http://127.0.0.1:11311"}],
            "cluster": {
                "cache_transfer_key_file": dir.path().join("missing.key").to_str().unwrap()
            }
        }))
        .unwrap();
        assert!(resolve_cache_transfer_key(&missing_cfg).is_err());

        let unset_cfg = default_config();
        assert_eq!(resolve_cache_transfer_key(&unset_cfg).unwrap(), None);
    }

    #[test]
    fn test_display_ha_dim_validation() {
        // Valid with TLS https:// and fallback display.dim (inherits level/floor)
        let cfg = validate_config_value(&json!({
            "display": {
                "enabled": true,
                "nodes": ["studio1"],
                "dim": "20:00-07:30@0.25",
                "tz": "America/New_York",
                "ha_dim": {
                    "url": "https://ha.local:8123",
                    "token_file": "/Users/test/.pxt_ha_token",
                    "lights": "area:office"
                }
            }
        }))
        .unwrap();
        let ha = cfg.display.ha_dim.unwrap();
        assert_eq!(ha.url, "https://ha.local:8123");
        assert_eq!(ha.lights, "area:office");
        assert_eq!(ha.sun_entity, None);
        assert_eq!(ha.level, None);
        assert_eq!(ha.floor, None);
        assert_eq!(ha.stale_s, 60.0);
        assert!(!ha.allow_insecure_http);

        // Valid LAN http:// when allow_insecure_http is explicitly opted in
        let cfg_lan = validate_config_value(&json!({
            "display": {
                "enabled": true,
                "nodes": ["studio1"],
                "dim": "20:00-07:30@0.25",
                "tz": "America/New_York",
                "ha_dim": {
                    "url": "http://192.168.86.251:8123",
                    "token_file": "/Users/test/.pxt_ha_token",
                    "lights": "area:office",
                    "allow_insecure_http": true
                }
            }
        }))
        .unwrap();
        assert!(cfg_lan.display.ha_dim.unwrap().allow_insecure_http);

        // Valid without display.dim when level is explicitly provided (wss://)
        let cfg2 = validate_config_value(&json!({
            "display": {
                "enabled": true,
                "nodes": ["studio1"],
                "ha_dim": {
                    "url": "wss://ha.example.com:8123",
                    "token_file": "/tmp/tok",
                    "lights": "light.desk,light.overhead",
                    "sun_entity": "sun.sun",
                    "level": 0.3,
                    "floor": 35,
                    "stale_s": 90.0
                }
            }
        }))
        .unwrap();
        let ha2 = cfg2.display.ha_dim.unwrap();
        assert_eq!(ha2.level, Some(0.3));
        assert_eq!(ha2.floor, Some(35));
        assert_eq!(ha2.stale_s, 90.0);
        assert_eq!(ha2.sun_entity.as_deref(), Some("sun.sun"));

        // Loopback http:// allowed without allow_insecure_http
        assert!(validate_config_value(&json!({
            "display": {
                "ha_dim": {
                    "url": "http://127.0.0.1:8123",
                    "token_file": "/tmp/tok",
                    "lights": "area:office",
                    "level": 0.25
                }
            }
        }))
        .is_ok());

        // Rejects missing level when display.dim is unset
        assert!(validate_config_value(&json!({
            "display": {
                "ha_dim": {
                    "url": "https://ha.local:8123",
                    "token_file": "/tmp/tok",
                    "lights": "area:office"
                }
            }
        }))
        .is_err());

        // Rejects unknown key with exact dotted path
        let err = validate_config_value(&json!({
            "display": {
                "dim": "20:00-07:30@0.25",
                "ha_dim": {
                    "url": "https://ha.local:8123",
                    "token_file": "/tmp/tok",
                    "lights": "area:office",
                    "bogus": true
                }
            }
        }))
        .unwrap_err();
        assert!(err.0.contains("display.ha_dim.bogus"), "got: {}", err.0);

        // Rejects cleartext non-loopback without opt-in, cleartext public IP even with opt-in,
        // multibyte UTF-8 malformed lights, invalid lights, invalid floor/level
        for bad in [
            json!({"url": "http://192.168.86.251:8123", "token_file": "/t", "lights": "area:office", "level": 0.25}),
            json!({"url": "ws://8.8.8.8:8123", "token_file": "/t", "lights": "area:office", "level": 0.25, "allow_insecure_http": true}),
            json!({"url": "https://ha.local:8123", "token_file": "/t", "lights": "abcdé", "level": 0.25}),
            json!({"url": "https://ha.local:8123", "token_file": "/t", "lights": "area:bad id", "level": 0.25}),
            json!({"url": "https://ha.local:8123", "token_file": "/t", "lights": "area:office", "level": 1.5}),
            json!({"url": "https://ha.local:8123", "token_file": "/t", "lights": "area:office", "level": 0.25, "floor": 256}),
        ] {
            assert!(
                validate_config_value(&json!({"display": {"ha_dim": bad}})).is_err(),
                "expected rejection for {bad}"
            );
        }
    }
}
