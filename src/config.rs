//! Configuration loading, strict validation, secret resolution, and CLI args (owned by V2-U1).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use crate::display::board::Dimmer;
use crate::solver::SolverConfig;
use crate::display::ha_dim::{build_template, parse_ws_url, DEFAULT_STALE_S};
use crate::types::{
    AppConfig, BackendConfig, BackendSpec, ClusterConfig, DisplayConfig, FeedConfig, HaDimConfig,
    IdleSleepConfig, IdleSleepNodeConfig, MirrorConfig, MoverConfig, PeerFetchConfig,
    RdmaLinkConfig, RequestLogConfig, SamplerConfig, SidecarConfig, StatsConfig, StickyConfig,
    SwitchGroupConfig, SwitcherConfig, TransportMode, WatchdogConfig,
};
use crate::util::{expand_tilde, parse_listen, read_secret_file};

const VALID_LAYOUTS: &[&str] = &["auto", "rows", "cols", "quad", "spark", "focus"];
const SWITCH_GROUP_SIZES: &[usize] = &[2, 4];
/// The group names and widths the model server's `/v1/internal/form` accepts; any other
/// combination is answered 400.
const WIRE_SWITCH_GROUPS: &[(&str, usize)] = &[("P12", 2), ("P34", 2), ("T4", 4)];

/// `a a_dev a_ip b b_dev b_ip` of each link in the default TB5 mesh.
const DEFAULT_RDMA_LINKS: &str = "\
    studio1 rdma_en2  10.254.12.1 studio2 rdma_en2  10.254.12.2
    studio1 rdma_en13 10.254.13.1 studio3 rdma_en13 10.254.13.3
    studio1 rdma_en3  10.254.14.1 studio4 rdma_en13 10.254.14.4
    studio2 rdma_en4  10.254.23.2 studio3 rdma_en2  10.254.23.3
    studio2 rdma_en3  10.254.24.2 studio4 rdma_en2  10.254.24.4
    studio3 rdma_en4  10.254.34.3 studio4 rdma_en4  10.254.34.4";

/// Configuration loading or validation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

fn err(message: impl Into<String>) -> ConfigError {
    ConfigError(message.into())
}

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
                    let val = it.next().ok_or_else(|| format!("missing value for {s}"))?;
                    out.config = Some(PathBuf::from(val));
                }
                other => {
                    let (flag, val) = other
                        .split_once('=')
                        .filter(|(flag, _)| matches!(*flag, "-c" | "--config"))
                        .ok_or_else(|| format!("unexpected argument: {other}"))?;
                    if val.is_empty() {
                        return Err(format!("missing value for {flag}"));
                    }
                    out.config = Some(PathBuf::from(val));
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

    let default_node_addrs = [
        ("studio1", "127.0.0.1"),
        ("studio2", "10.254.12.2"),
        ("studio3", "10.254.13.3"),
        ("studio4", "10.254.14.4"),
    ]
    .map(|(name, addr)| (name.to_string(), addr.to_string()));

    let default_rdma_links = DEFAULT_RDMA_LINKS.lines().map(|line| {
        let mut fields = line.split_whitespace().map(str::to_string);
        let mut next = || fields.next().unwrap_or_default();
        RdmaLinkConfig {
            a: next(),
            a_dev: next(),
            a_ip: next(),
            b: next(),
            b_dev: next(),
            b_ip: next(),
            preferred: false,
        }
    });

    AppConfig {
        listen: "0.0.0.0:11234".to_string(),
        title: "mlx-router".to_string(),
        api_key_env: Some("MLX_ROUTER_API_KEY".to_string()),
        api_key_file: None,
        client_keys_file: None,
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
            node_addrs: BTreeMap::from(default_node_addrs),
            rdma_links: default_rdma_links.collect(),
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
                prompt_calm_s: 15.0,
                backoff_s: 120.0,
                hold_max_s: 4.5,
                down_drain_s: 60.0,
                recover_hold_s: 120.0,
                recover_hold_max: 32,
                tp4_floor_mib: 16384,
                hold_s: 30.0,
                tp2_floor_mib: 16384,
                min_group_size: 1,
                mixed_min_group_size: 1,
                groups: None,
                solver: SolverConfig::default(),
            },
            watchdog: WatchdogConfig {
                enabled: true,
                poll_s: 5.0,
                stall_s: 120.0,
                prefill_stall_s: 300.0,
            },
            idle_sleep: IdleSleepConfig::default(),
        },
        stats: StatsConfig::default(),
        sidecar: SidecarConfig::default(),
    }
}

fn default_members_from_backends(backends: &[BackendConfig]) -> BTreeMap<String, Vec<String>> {
    backends
        .iter()
        .filter(|b| !b.box_name.is_empty())
        .map(|b| (b.name.clone(), vec![b.box_name.clone()]))
        .collect()
}

/// One JSON object of the config, known to hold only allowed keys, plus its dotted path.
struct Section<'a> {
    obj: &'a Map<String, Value>,
    path: String,
}

impl<'a> Section<'a> {
    fn new(val: &'a Value, path: &str, allowed: &[&str]) -> Result<Self, ConfigError> {
        let name = if path.is_empty() { "config" } else { path };
        let section = Self {
            obj: object(val, name)?,
            path: path.to_string(),
        };
        match section.obj.keys().find(|k| !allowed.contains(&k.as_str())) {
            Some(key) => Err(err(format!("unknown config key: {}", section.child(key)))),
            None => Ok(section),
        }
    }

    fn child(&self, key: &str) -> String {
        if self.path.is_empty() {
            key.to_string()
        } else {
            format!("{}.{key}", self.path)
        }
    }

    fn get(&self, key: &str) -> Option<&'a Value> {
        self.obj.get(key)
    }

    /// The parsed value of `key`, or `None` when the key is absent.
    fn opt<T>(&self, key: &str, parse: impl Parser<T>) -> Result<Option<T>, ConfigError> {
        self.get(key)
            .map(|v| parse(v, &self.child(key)))
            .transpose()
    }

    /// Overwrite `slot` with the parsed value of `key` when the key is present.
    fn set<T>(&self, key: &str, slot: &mut T, parse: impl Parser<T>) -> Result<(), ConfigError> {
        if let Some(value) = self.opt(key, parse)? {
            *slot = value;
        }
        Ok(())
    }
}

/// `(value, dotted path)` to a typed config value.
trait Parser<T>: FnOnce(&Value, &str) -> Result<T, ConfigError> {}
impl<T, F: FnOnce(&Value, &str) -> Result<T, ConfigError>> Parser<T> for F {}

/// Reject keys that are neither a listed field nor an `extra`, then parse each present field
/// into the same-named field of `$target`. Returns the [`Section`] for the extras.
macro_rules! section {
    ($val:expr, $path:expr, $target:expr, [$($extra:literal),*], { $($field:ident: $parse:expr,)* }) => {{
        let s = Section::new($val, $path, &[$(stringify!($field),)* $($extra),*])?;
        $(s.set(stringify!($field), &mut $target.$field, $parse)?;)*
        s
    }};
}

/// [`section!`] over the optional object `$parent.$key`, filling `$target.$key`.
macro_rules! subsection {
    ($parent:expr, $target:expr, $key:ident, $fields:tt) => {
        if let Some(v) = $parent.get(stringify!($key)) {
            section!(
                v,
                &$parent.child(stringify!($key)),
                $target.$key,
                [],
                $fields
            );
        }
    };
}

/// Accept JSON `null` as `None`, else parse with `parse`.
fn nullable<T>(parse: impl Parser<T>) -> impl Parser<Option<T>> {
    |val: &Value, path: &str| {
        if val.is_null() {
            Ok(None)
        } else {
            parse(val, path).map(Some)
        }
    }
}

fn expect<T>(value: Option<T>, path: &str, what: &str) -> Result<T, ConfigError> {
    value.ok_or_else(|| err(format!("{path} must be {what}")))
}

fn object<'a>(val: &'a Value, path: &str) -> Result<&'a Map<String, Value>, ConfigError> {
    expect(val.as_object(), path, "a JSON object")
}

fn flag(val: &Value, path: &str) -> Result<bool, ConfigError> {
    expect(val.as_bool(), path, "a boolean")
}

fn string(val: &Value, path: &str) -> Result<String, ConfigError> {
    expect(val.as_str().map(str::to_string), path, "a string")
}

fn nonempty(val: &Value, path: &str) -> Result<String, ConfigError> {
    let s = val.as_str().filter(|s| !s.trim().is_empty());
    expect(s.map(str::to_string), path, "a non-empty string")
}

fn opt_nonempty(val: &Value, path: &str) -> Result<Option<String>, ConfigError> {
    nullable(nonempty)(val, path)
        .map_err(|_| err(format!("{path} must be a non-empty string or null")))
}

fn count(val: &Value, path: &str) -> Result<usize, ConfigError> {
    let n = val.as_u64().and_then(|v| usize::try_from(v).ok());
    expect(n.filter(|&v| v > 0), path, "a positive integer")
}

fn size(val: &Value, path: &str) -> Result<usize, ConfigError> {
    let n = val.as_u64().and_then(|v| usize::try_from(v).ok());
    expect(n, path, "a non-negative integer")
}

fn uint(val: &Value, path: &str) -> Result<u64, ConfigError> {
    expect(val.as_u64(), path, "a non-negative integer")
}

fn core_count(val: &Value, path: &str) -> Result<u32, ConfigError> {
    let n = count(val, path)?;
    u32::try_from(n).map_err(|_| err(format!("{path} out of range")))
}

fn finite(val: &Value, path: &str) -> Result<f64, ConfigError> {
    let n = val.as_f64().filter(|v| v.is_finite());
    expect(n, path, "a finite number")
}

fn positive(val: &Value, path: &str) -> Result<f64, ConfigError> {
    let n = val.as_f64().filter(|v| v.is_finite() && *v > 0.0);
    expect(n, path, "a positive number")
}

fn non_negative(val: &Value, path: &str) -> Result<f64, ConfigError> {
    let n = val.as_f64().filter(|v| v.is_finite() && *v >= 0.0);
    expect(n, path, "a non-negative number")
}

fn http_url(val: &Value, path: &str) -> Result<String, ConfigError> {
    let raw = val.as_str().unwrap_or_default();
    crate::util::parse_http_url(raw).map_err(|e| {
        if e.contains("port must be between 1 and 65535") {
            err(format!("{path} port must be between 1 and 65535"))
        } else {
            err(format!("{path} must be a valid http:// or https:// URL"))
        }
    })?;
    Ok(raw.to_string())
}

fn string_list(val: &Value, path: &str) -> Result<Vec<String>, ConfigError> {
    let list = val.as_array().and_then(|a| {
        a.iter()
            .map(|item| nonempty(item, path).ok())
            .collect::<Option<Vec<_>>>()
    });
    expect(list, path, "a list of non-empty strings")
}

fn dim_spec(val: &Value, path: &str) -> Result<String, ConfigError> {
    let spec = val
        .as_str()
        .ok_or_else(|| err(format!("{path} must be a string or null")))?;
    Dimmer::new(spec, "UTC").map_err(|e| err(format!("{path}: {e}")))?;
    Ok(spec.to_string())
}

fn listen_addr(val: &Value, path: &str) -> Result<String, ConfigError> {
    let listen = string(val, path)?;
    parse_listen(&listen).map_err(ConfigError)?;
    Ok(listen)
}

/// Strictly validate a raw JSON `Value` against v1 + v2 cluster configuration schemas,
/// merging defaults and rejecting any unknown key with its exact dotted path.
pub fn validate_config_value(raw: &Value) -> Result<AppConfig, ConfigError> {
    let mut cfg = default_config();
    let root = section!(raw, "", cfg,
    ["sticky", "request_log", "stats", "feed", "sampler", "display", "cluster", "sidecar"],
    {
        listen: listen_addr,
        title: string,
        api_key_env: opt_nonempty,
        api_key_file: opt_nonempty,
        client_keys_file: opt_nonempty,
        read_timeout_s: positive,
        probe_ttl_s: positive,
        backends: |v, _| validate_backends(v),
    });

    subsection!(root, cfg, sticky, {
        table_size: count,
        file: opt_nonempty,
    });
    subsection!(root, cfg, request_log, {
        path: opt_nonempty,
        max_mb: positive,
    });
    subsection!(root, cfg, stats, {
        enabled: flag,
        db_path: opt_nonempty,
        electricity_usd_per_kwh: non_negative,
    });
    subsection!(root, cfg, feed, {
        size: count,
        prompt_tail_chars: count,
    });
    subsection!(root, cfg, sampler, {
        interval_s: positive,
        history: count,
    });

    if let Some(v) = root.get("display") {
        validate_display(v, &mut cfg.display)?;
    }
    validate_cluster(
        root.get("cluster"),
        &cfg.backends,
        &cfg.display,
        &mut cfg.cluster,
    )?;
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
    let backend_urls = |v: &Value, path: &str| {
        let mut out = BTreeMap::new();
        for (name, url) in object(v, path)? {
            if !backends.iter().any(|b| &b.name == name) {
                return Err(err(format!(
                    "{path}.{name} does not match any configured backend"
                )));
            }
            out.insert(name.clone(), http_url(url, &format!("{path}.{name}"))?);
        }
        Ok(out)
    };
    section!(val, "sidecar", sidecar, [], {
        enabled: flag,
        models: |v, path| {
            let models = string_list(v, path)?;
            Ok(models.iter().map(|m| m.trim().to_string()).collect())
        },
        primary_model: string,
        idle_reclaim_s: non_negative,
        backends: backend_urls,
    });

    if !sidecar.enabled {
        return Ok(());
    }
    let missing = [
        (sidecar.models.is_empty(), "models must not be empty"),
        (
            sidecar.primary_model.trim().is_empty(),
            "primary_model must be non-empty",
        ),
        (sidecar.backends.is_empty(), "backends must not be empty"),
    ];
    match missing.iter().find(|(is_missing, _)| *is_missing) {
        Some((_, what)) => Err(err(format!("sidecar.{what} when sidecar.enabled is true"))),
        None => Ok(()),
    }
}

fn validate_backends(val: &Value) -> Result<Vec<BackendConfig>, ConfigError> {
    let arr = val
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or_else(|| err("backends must be a non-empty list"))?;

    let mut seen_names = HashSet::new();
    let mut out = Vec::with_capacity(arr.len());

    for (idx, item) in arr.iter().enumerate() {
        let s = Section::new(
            item,
            &format!("backends[{idx}]"),
            &[
                "name",
                "url",
                "box",
                "mem_total_gb",
                "chip",
                "cpu_cores",
                "gpu_cores",
            ],
        )?;
        let name = s
            .opt("name", nonempty)?
            .ok_or_else(|| err(format!("{} must be a non-empty string", s.child("name"))))?;
        if !seen_names.insert(name.clone()) {
            return Err(err(format!("duplicate backend name: {name:?}")));
        }
        let url = s.opt("url", http_url)?.ok_or_else(|| {
            err(format!(
                "{} must be a valid http:// or https:// URL",
                s.child("url")
            ))
        })?;

        let cfg = BackendConfig {
            name,
            url,
            box_name: s.opt("box", string)?.unwrap_or_default(),
            mem_total_gb: s.opt("mem_total_gb", nullable(positive))?.flatten(),
            chip: s.opt("chip", nullable(nonempty))?.flatten(),
            cpu_cores: s.opt("cpu_cores", nullable(core_count))?.flatten(),
            gpu_cores: s.opt("gpu_cores", nullable(core_count))?.flatten(),
        };
        BackendSpec::from_config(&cfg).map_err(ConfigError)?;
        out.push(cfg);
    }

    Ok(out)
}

fn validate_display(val: &Value, display: &mut DisplayConfig) -> Result<(), ConfigError> {
    let s = section!(val, "display", display, ["ha_dim", "mirror"], {
        enabled: flag,
        nodes: string_list,
        layout: |v, path| {
            let layout = string(v, path)?;
            if !VALID_LAYOUTS.contains(&layout.as_str()) {
                return Err(err(format!(
                    "{path} {layout:?} must be one of {VALID_LAYOUTS:?}"
                )));
            }
            Ok(layout)
        },
        rotate_s: positive,
        ttl_s: positive,
        ingest_key_file: opt_nonempty,
        state_file: opt_nonempty,
        dim: nullable(dim_spec),
        tz: |v, path| {
            let tz = nonempty(v, path)?;
            jiff::tz::TimeZone::get(&tz)
                .map_err(|_| err(format!("unknown timezone in {path}: {tz:?}")))?;
            Ok(tz)
        },
    });
    if display.enabled && display.nodes.is_empty() {
        return Err(err(
            "display.nodes must not be empty when display.enabled is true",
        ));
    }

    if let Some(v) = s.get("ha_dim") {
        let parse = |v: &Value, _: &str| validate_ha_dim(v, display.dim.is_some());
        display.ha_dim = nullable(parse)(v, "")?;
    }

    subsection!(s, display, mirror, {
        enabled: flag,
        url: nullable(http_url),
        key_file: opt_nonempty,
    });
    if display.mirror.enabled && display.mirror.url.is_none() {
        return Err(err(
            "display.mirror.url is required when display.mirror.enabled is true",
        ));
    }

    Ok(())
}

fn validate_ha_dim(val: &Value, has_dim: bool) -> Result<HaDimConfig, ConfigError> {
    let s = Section::new(
        val,
        "display.ha_dim",
        &[
            "url",
            "token_file",
            "lights",
            "sun_entity",
            "level",
            "floor",
            "stale_s",
            "allow_insecure_http",
        ],
    )?;
    let required = |key: &str| {
        s.opt(key, nonempty)?
            .ok_or_else(|| err(format!("{} is required", s.child(key))))
    };

    let url = required("url")?;
    let allow_insecure_http = s.opt("allow_insecure_http", flag)?.unwrap_or(false);
    parse_ws_url(&url, allow_insecure_http).map_err(|e| err(format!("display.ha_dim.url: {e}")))?;
    let token_file = required("token_file")?;
    let lights = required("lights")?;
    let sun_entity = s.opt("sun_entity", opt_nonempty)?.flatten();
    build_template(&lights, sun_entity.as_deref())
        .map_err(|e| err(format!("display.ha_dim: {e}")))?;

    let level = s.opt("level", nullable(positive))?.flatten();
    if let Some(lvl) = level.filter(|&lvl| lvl > 1.0) {
        return Err(err(format!(
            "display.ha_dim.level {lvl} must be > 0 and <= 1"
        )));
    }
    let floor = s.opt("floor", nullable(uint))?.flatten();
    let floor = floor
        .map(|n| {
            u8::try_from(n).map_err(|_| err(format!("display.ha_dim.floor {n} must be 0 to 255")))
        })
        .transpose()?;
    let stale_s = s.opt("stale_s", positive)?;

    if level.is_none() && !has_dim {
        return Err(err(
            "display.ha_dim.level is required when display.dim is not set",
        ));
    }

    Ok(HaDimConfig {
        url,
        token_file,
        lights,
        sun_entity,
        level,
        floor,
        stale_s: stale_s.unwrap_or(DEFAULT_STALE_S),
        allow_insecure_http,
    })
}

fn validate_cluster(
    raw_cluster: Option<&Value>,
    backends: &[BackendConfig],
    display: &DisplayConfig,
    cluster: &mut ClusterConfig,
) -> Result<(), ConfigError> {
    let mut members_overridden = false;
    let mut leader_explicitly_set = false;

    if let Some(val) = raw_cluster {
        let s = section!(val, "cluster", cluster,
        ["members", "peer_fetch", "mover", "switcher", "watchdog", "idle_sleep"],
        {
            enabled: flag,
            layout_dir: nonempty,
            internal_key_file: opt_nonempty,
            cache_transfer_key_file: opt_nonempty,
            backend_api_key_file: opt_nonempty,
            node_addrs: node_addrs,
            rdma_links: rdma_links,
            window_ports: window_ports,
        });
        if let Some(members) = s.opt("members", nullable(cluster_members))?.flatten() {
            members_overridden = true;
            cluster.members = members;
        }
        subsection!(s, cluster, peer_fetch, {
            enabled: flag,
            transport: transport_mode,
            timeout_s: positive,
            offer_grace_ms: uint,
            min_bytes_per_s: uint,
        });
        subsection!(s, cluster, mover, {
            enabled: flag,
            interval_s: positive,
            max_concurrent: count,
        });
        leader_explicitly_set = s.get("switcher").and_then(|v| v.get("leader")).is_some();
        subsection!(s, cluster, switcher, {
            enabled: flag,
            leader: opt_nonempty,
            up_stable_s: non_negative,
            calm_s: non_negative,
            prompt_calm_s: non_negative,
            backoff_s: non_negative,
            hold_max_s: positive,
            down_drain_s: positive,
            recover_hold_s: finite,
            recover_hold_max: size,
            tp4_floor_mib: uint,
            hold_s: non_negative,
            tp2_floor_mib: uint,
            min_group_size: validate_min_group_size,
            mixed_min_group_size: validate_min_group_size,
            groups: |v, _| validate_switch_groups(v, backends),
            solver: validate_solver,
        });
        subsection!(s, cluster, watchdog, {
            enabled: flag,
            poll_s: positive,
            stall_s: positive,
            prefill_stall_s: positive,
        });
        if let Some(v) = s.get("idle_sleep") {
            validate_idle_sleep(v, backends, display, &mut cluster.idle_sleep)?;
        }
    }

    if !members_overridden {
        cluster.members = default_members_from_backends(backends);
    }

    let switcher = &mut cluster.switcher;
    for (field, width) in [
        ("min_group_size", switcher.min_group_size),
        ("mixed_min_group_size", switcher.mixed_min_group_size),
    ] {
        let has_matching_group = switcher
            .groups
            .as_ref()
            .is_some_and(|groups| groups.values().any(|g| g.members.len() as u32 == width));
        if width > 1 && !has_matching_group {
            return Err(err(format!(
                "cluster.switcher.{field} ({width}) requires cluster.switcher.groups with at least one {width}-member group"
            )));
        }
    }
    if switcher.solver.policy != crate::solver::SolverPolicy::Legacy
        && (!switcher.enabled || switcher.groups.is_none())
    {
        return Err(err(
            "cluster.switcher.solver requires grouped switcher mode (cluster.switcher.enabled and cluster.switcher.groups)",
        ));
    }
    if switcher.recover_hold_s > 0.0 && switcher.recover_hold_s < switcher.hold_max_s {
        return Err(err(format!(
            "cluster.switcher.recover_hold_s ({}) must be <= 0 or >= cluster.switcher.hold_max_s ({})",
            switcher.recover_hold_s, switcher.hold_max_s
        )));
    }

    if let Some(ref leader) = switcher.leader {
        if !backends.iter().any(|b| &b.name == leader) {
            if leader_explicitly_set || switcher.enabled {
                return Err(err(format!(
                    "cluster.switcher.leader {leader:?} does not match any configured backend"
                )));
            }
            // Keep v1 configs with custom backend names valid when cluster/switcher is untouched.
            switcher.leader = None;
        }
    }

    Ok(())
}

fn validate_idle_sleep_nodes(
    val: &Value, path: &str, backends: &[BackendConfig],
) -> Result<BTreeMap<String, IdleSleepNodeConfig>, ConfigError> {
    let mut out = BTreeMap::new();
    for (name, node_val) in object(val, path)? {
        let np = format!("{path}.{name}");
        let backend = backends.iter().find(|b| &b.name == name)
            .ok_or_else(|| err(format!("{np} does not match any configured backend")))?;
        if BackendSpec::from_config(backend).is_ok_and(|s| {
            let h = s.host.trim().trim_matches(['[', ']']);
            h.eq_ignore_ascii_case("localhost") || h.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
        }) {
            return Err(err(format!("{np} targets loopback backend {:?}; router host cannot sleep itself", backend.url)));
        }
        let s = Section::new(node_val, &np, &["lan_ip", "mac", "alt_macs", "ssh_host", "wake_port"])?;
        let lan_ip = s.opt("lan_ip", nonempty)?.ok_or_else(|| err(format!("{np}.lan_ip is required")))?;
        let ip = lan_ip.trim().parse::<IpAddr>().map_err(|_| err(format!("{np}.lan_ip must be a valid IP address")))?;
        if ip.is_loopback() { return Err(err(format!("{np}.lan_ip must not be a loopback address"))); }
        let mac = s.opt("mac", nonempty)?.ok_or_else(|| err(format!("{np}.mac is required")))?;
        crate::cluster::sleep::parse_mac(&mac).map_err(|e| err(format!("{np}.mac: {e}")))?;
        let alt_macs = s.get("alt_macs").map(|v| -> Result<Vec<String>, ConfigError> {
            let list = string_list(v, &format!("{np}.alt_macs"))?;
            for (i, a) in list.iter().enumerate() { crate::cluster::sleep::parse_mac(a).map_err(|e| err(format!("{np}.alt_macs[{i}]: {e}")))?; }
            Ok(list)
        }).transpose()?.unwrap_or_default();
        let ssh_host = s.opt("ssh_host", opt_nonempty)?.flatten().map(|h| h.trim().to_string());
        if ssh_host.as_deref().is_some_and(|h| h.starts_with('-') || h.chars().any(|c| c.is_whitespace() || c.is_control())) {
            return Err(err(format!("{np}.ssh_host must not start with '-' or contain whitespace/control characters")));
        }
        let wake_port = s.get("wake_port").map(|v| {
            v.as_u64().and_then(|n| u16::try_from(n).ok()).filter(|&n| n > 0)
                .ok_or_else(|| err(format!("{np}.wake_port must be an integer between 1 and 65535")))
        }).transpose()?.unwrap_or(22);
        out.insert(name.clone(), IdleSleepNodeConfig {
            lan_ip: lan_ip.trim().into(), mac: mac.trim().into(), alt_macs, ssh_host, wake_port,
        });
    }
    Ok(out)
}

fn validate_idle_sleep(
    val: &Value, backends: &[BackendConfig], display: &DisplayConfig, idle_sleep: &mut IdleSleepConfig,
) -> Result<(), ConfigError> {
    let ipv4 = |v: &Value, p: &str| {
        let raw = nonempty(v, p)?;
        let t = raw.trim();
        t.parse::<Ipv4Addr>().map_err(|_| err(format!("{p} must be a valid IPv4 address")))?;
        Ok(t.to_string())
    };
    section!(val, "cluster.idle_sleep", idle_sleep, [], {
        enabled: flag, idle_timeout_s: positive, drain_timeout_s: positive, wake_timeout_s: positive,
        poll_interval_s: positive, broadcast_addr: nullable(ipv4), wake_on_request: flag,
        allow_without_latch_guard: flag, nodes: |v, p| validate_idle_sleep_nodes(v, p, backends),
    });
    if !idle_sleep.enabled { return Ok(()); }
    if idle_sleep.nodes.is_empty() { return Err(err("cluster.idle_sleep.nodes must not be empty when enabled")); }
    if idle_sleep.nodes.len() >= backends.len() { return Err(err("cluster.idle_sleep.nodes must leave at least one backend awake")); }
    if idle_sleep.wake_timeout_s <= crate::cluster::sleep::SLEEP_SETTLE_GRACE_S {
        return Err(err(format!("cluster.idle_sleep.wake_timeout_s ({}) must be > {:.0}s sleep settle grace", idle_sleep.wake_timeout_s, crate::cluster::sleep::SLEEP_SETTLE_GRACE_S)));
    }
    if !idle_sleep.allow_without_latch_guard {
        if !display.enabled { return Err(err("cluster.idle_sleep requires display.enabled for fail-closed Latch telemetry (or allow_without_latch_guard: true)")); }
        for name in idle_sleep.nodes.keys() {
            let bx = backends.iter().find(|b| &b.name == name).map_or("", |b| b.box_name.as_str());
            if bx.is_empty() || !display.nodes.iter().any(|n| n == bx) {
                return Err(err(format!("cluster.idle_sleep.nodes.{name} requires backend box {bx:?} in display.nodes (or allow_without_latch_guard: true)")));
            }
        }
    }
    Ok(())
}

fn cluster_members(val: &Value, path: &str) -> Result<BTreeMap<String, Vec<String>>, ConfigError> {
    let mut members = BTreeMap::new();
    for (group, boxes) in object(val, path)? {
        if group.trim().is_empty() {
            return Err(err(format!("{path} keys must be non-empty strings")));
        }
        let arr = boxes.as_array().filter(|a| !a.is_empty()).ok_or_else(|| {
            err(format!(
                "{path}.{group} must be a non-empty list of strings"
            ))
        })?;
        let boxes = arr
            .iter()
            .enumerate()
            .map(|(idx, b)| nonempty(b, &format!("{path}.{group}[{idx}]")))
            .collect::<Result<_, _>>()?;
        members.insert(group.clone(), boxes);
    }
    Ok(members)
}

fn node_addrs(val: &Value, path: &str) -> Result<BTreeMap<String, String>, ConfigError> {
    let mut out = BTreeMap::new();
    for (box_name, addr) in object(val, path)? {
        if box_name.trim().is_empty() {
            return Err(err(format!("{path} keys must be non-empty strings")));
        }
        let addr = nonempty(addr, &format!("{path}.{box_name}"))?;
        if addr.chars().any(char::is_whitespace) {
            return Err(err(format!(
                "{path}.{box_name} must not contain whitespace"
            )));
        }
        out.insert(box_name.clone(), addr);
    }
    Ok(out)
}

/// An explicit link list, or `"auto"` (empty: links are discovered at runtime).
fn rdma_links(val: &Value, path: &str) -> Result<Vec<RdmaLinkConfig>, ConfigError> {
    if val.as_str() == Some("auto") {
        return Ok(Vec::new());
    }
    let arr = val
        .as_array()
        .ok_or_else(|| err(format!("{path} must be a list or \"auto\"")))?;
    arr.iter()
        .enumerate()
        .map(|(idx, item)| {
            let link = Section::new(
                item,
                &format!("{path}[{idx}]"),
                &["a", "a_dev", "a_ip", "b", "b_dev", "b_ip", "preferred"],
            )?;
            let text = |key: &str| {
                link.opt(key, nonempty)?
                    .ok_or_else(|| err(format!("{} must be a non-empty string", link.child(key))))
            };
            let ip = |key: &str| {
                let s = text(key)?;
                s.parse::<IpAddr>()
                    .map_err(|_| err(format!("{} must be a valid IP address", link.child(key))))?;
                Ok::<_, ConfigError>(s)
            };
            let preferred = link.opt("preferred", flag)?.unwrap_or(false);
            Ok(RdmaLinkConfig {
                a: text("a")?,
                a_dev: text("a_dev")?,
                a_ip: ip("a_ip")?,
                b: text("b")?,
                b_dev: text("b_dev")?,
                b_ip: ip("b_ip")?,
                preferred,
            })
        })
        .collect()
}

fn window_ports(val: &Value, path: &str) -> Result<Vec<u16>, ConfigError> {
    let arr = val
        .as_array()
        .ok_or_else(|| err(format!("{path} must be a list")))?;
    arr.iter()
        .enumerate()
        .map(|(idx, v)| {
            v.as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .filter(|&n| n > 0)
                .ok_or_else(|| {
                    err(format!(
                        "{path}[{idx}] must be an integer between 1 and 65535"
                    ))
                })
        })
        .collect()
}

fn transport_mode(val: &Value, path: &str) -> Result<TransportMode, ConfigError> {
    match string(val, path)?.as_str() {
        "auto" => Ok(TransportMode::Auto),
        "rdma" => Ok(TransportMode::Rdma),
        "relay" => Ok(TransportMode::Relay),
        s => Err(err(format!(
            "{path} {s:?} must be one of [\"auto\", \"rdma\", \"relay\"]"
        ))),
    }
}

fn validate_switch_coordinator(val: &Value, path: &str) -> Result<String, ConfigError> {
    let raw = nonempty(val, path)?;
    let valid = raw
        .rsplit_once(':')
        .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok_and(|p| p > 0));
    if !valid {
        return Err(err(format!("{path} must be host:port, got {raw:?}")));
    }
    Ok(raw)
}

fn validate_min_group_size(val: &Value, path: &str) -> Result<u32, ConfigError> {
    let n = uint(val, path)?;
    match n {
        1 | 2 | 4 => Ok(n as u32),
        _ => Err(err(format!("{path} must be 1, 2, or 4, got {n}"))),
    }
}

fn validate_switch_group(
    name: &str,
    val: &Value,
    backend_names: &HashSet<&str>,
) -> Result<SwitchGroupConfig, ConfigError> {
    let path = format!("cluster.switcher.groups.{name}");
    if name.trim().is_empty() {
        return Err(err(
            "cluster.switcher.groups keys must be non-empty strings",
        ));
    }
    if backend_names.contains(name) {
        return Err(err(format!(
            "{path} collides with a backend name; physical pins address backends"
        )));
    }
    let s = Section::new(val, &path, &["members", "coordinator"])?;

    let members_path = s.child("members");
    let arr = s
        .get("members")
        .and_then(Value::as_array)
        .ok_or_else(|| err(format!("{members_path} must be a list of backend names")))?;
    let mut members: Vec<String> = Vec::with_capacity(arr.len());
    for (idx, m) in arr.iter().enumerate() {
        let member = nonempty(m, &format!("{members_path}[{idx}]"))?;
        if !backend_names.contains(member.as_str()) {
            return Err(err(format!(
                "{members_path}[{idx}] {member:?} does not match any configured backend"
            )));
        }
        if members.contains(&member) {
            return Err(err(format!(
                "{members_path} lists {member:?} more than once"
            )));
        }
        members.push(member);
    }
    if !SWITCH_GROUP_SIZES.contains(&members.len()) {
        return Err(err(format!(
            "{members_path} must have 2 or 4 members, got {}",
            members.len()
        )));
    }

    let coordinator = s
        .opt("coordinator", validate_switch_coordinator)?
        .ok_or_else(|| err(format!("{path}.coordinator is required")))?;
    Ok(SwitchGroupConfig {
        members,
        coordinator,
    })
}

/// `cluster.switcher.solver`: unknown keys fail with their dotted path, then `validate()`
/// rejects non-finite and out-of-range values.
fn validate_solver(val: &Value, path: &str) -> Result<SolverConfig, ConfigError> {
    let obj = object(val, path)?;
    let known = serde_json::to_value(SolverConfig::default()).unwrap_or_default();
    if let Some(key) = obj.keys().find(|k| known.get(k.as_str()).is_none()) {
        return Err(err(format!("unknown config key: {path}.{key}")));
    }
    let solver: SolverConfig = serde_json::from_value(val.clone())
        .map_err(|e| err(format!("{path} is invalid: {e}")))?;
    solver
        .validate()
        .map_err(|e| err(format!("{path}: {e}")))?;
    if solver.probe_enabled {
        return Err(err(format!(
            "{path}.probe_enabled: idle probe runner is not yet wired in Phase 1"
        )));
    }
    Ok(solver)
}

/// Fixed TP groups: each member a configured backend, sizes 2 or 4, pairs disjoint, one size-4 group at most.
fn validate_switch_groups(
    val: &Value,
    backends: &[BackendConfig],
) -> Result<Option<BTreeMap<String, SwitchGroupConfig>>, ConfigError> {
    if val.is_null() {
        return Ok(None);
    }
    let obj = object(val, "cluster.switcher.groups")?;
    if obj.is_empty() {
        return Err(err(
            "cluster.switcher.groups must define at least one group (omit it for 2-state switching)",
        ));
    }
    let backend_names: HashSet<&str> = backends.iter().map(|b| b.name.as_str()).collect();
    let mut groups = BTreeMap::new();
    for (name, gv) in obj {
        groups.insert(
            name.clone(),
            validate_switch_group(name, gv, &backend_names)?,
        );
    }

    let mut paired: HashMap<&str, &str> = HashMap::new();
    let mut wide: Option<&str> = None;
    for (name, g) in &groups {
        if g.members.len() == 4 {
            if let Some(other) = wide.replace(name) {
                return Err(err(format!(
                    "cluster.switcher.groups allows one 4-member group, got {other:?} and {name:?}"
                )));
            }
            continue;
        }
        for m in &g.members {
            if let Some(other) = paired.insert(m, name) {
                return Err(err(format!(
                    "cluster.switcher.groups pairs {other:?} and {name:?} both contain {m:?}"
                )));
            }
        }
    }
    for (name, g) in &groups {
        if !WIRE_SWITCH_GROUPS.contains(&(name.as_str(), g.members.len())) {
            return Err(err(format!(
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
        .map_err(|e| err(format!("cannot read config file {path:?}: {e}")))?;
    let raw: Value = serde_json::from_str(&text)
        .map_err(|e| err(format!("invalid JSON in config file {path:?}: {e}")))?;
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
            .map_err(|e| err(format!("cannot read api_key_file {key_file:?}: {e}")))?;
        return Ok(val.filter(|s| !s.is_empty()));
    }
    Ok(None)
}

/// Resolve and validate `client_keys_file` when configured (must be readable & valid JSON if present).
pub fn resolve_client_keys_store(
    cfg: &AppConfig,
) -> Result<Option<crate::keys::ClientKeyStore>, ConfigError> {
    let Some(ref raw_path) = cfg.client_keys_file else {
        return Ok(None);
    };
    let expanded = expand_tilde(raw_path);
    crate::keys::ClientKeyStore::from_file(expanded)
        .map(Some)
        .map_err(err)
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
        .map_err(|e| err(format!("cannot read {field} {key_file:?}: {e}")))?;
    match val.filter(|s| !s.is_empty()) {
        Some(secret) => Ok(Some(secret)),
        None => Err(err(format!("{field} {key_file:?} is empty"))),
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

    #[test]
    fn test_solver_config_section() {
        let cfg = validate_config_value(&json!({})).unwrap();
        let sv = &cfg.cluster.switcher.solver;
        assert_eq!(sv.policy, crate::solver::SolverPolicy::Legacy);
        assert!(!sv.probe_enabled);
        assert_eq!(*sv, SolverConfig::default());

        let err_ungrouped = validate_config_value(&json!({"cluster": {"switcher": {"solver": {
            "policy": "shadow",
        }}}}))
        .unwrap_err()
        .to_string();
        assert!(
            err_ungrouped.contains("cluster.switcher.solver requires grouped switcher mode"),
            "{err_ungrouped}"
        );

        let err_groups_disabled = validate_config_value(&json!({
            "backends": [
                {"name": "S1", "url": "http://127.0.0.1:11311"},
                {"name": "S2", "url": "http://127.0.0.1:11312"}
            ],
            "cluster": {
                "switcher": {
                    "enabled": false,
                    "groups": {
                        "P12": {"members": ["S1", "S2"], "coordinator": "127.0.0.1:11442"}
                    },
                    "solver": {"policy": "shadow"}
                }
            }
        }))
        .unwrap_err()
        .to_string();
        assert!(
            err_groups_disabled.contains("cluster.switcher.solver requires grouped switcher mode"),
            "{err_groups_disabled}"
        );

        let cfg = validate_config_value(&json!({
            "backends": [
                {"name": "S1", "url": "http://127.0.0.1:11311"},
                {"name": "S2", "url": "http://127.0.0.1:11312"}
            ],
            "cluster": {
                "switcher": {
                    "enabled": true,
                    "groups": {
                        "P12": {"members": ["S1", "S2"], "coordinator": "127.0.0.1:11442"}
                    },
                    "solver": {
                        "policy": "shadow", "horizon_s": 45.0, "margin_down": 0.1, "margin_up": 0.3,
                    }
                }
            }
        }))
        .unwrap();
        let sv = &cfg.cluster.switcher.solver;
        assert_eq!(sv.policy, crate::solver::SolverPolicy::Shadow);
        assert_eq!(sv.horizon_s, 45.0);
        assert!(!sv.probe_enabled);
        assert_eq!(sv.min_dwell_s, SolverConfig::default().min_dwell_s);

        let err_probe = validate_config_value(&json!({"cluster": {"switcher": {"solver": {
            "probe_enabled": true,
        }}}}))
        .unwrap_err()
        .to_string();
        assert!(
            err_probe.contains("probe_enabled") && err_probe.contains("not yet wired"),
            "{err_probe}"
        );

        let cases = [
            (
                json!({"bogus": 1}),
                "unknown config key: cluster.switcher.solver.bogus",
            ),
            (
                json!({"margin_down": 0.3, "margin_up": 0.1}),
                "margin_up",
            ),
            (json!({"horizon_s": 1.0}), "horizon_s"),
            (json!({"horizon_s": "fast"}), "cluster.switcher.solver"),
            (json!({"policy": "bogus"}), "cluster.switcher.solver"),
        ];
        for (solver, want) in cases {
            let e = validate_config_value(&json!({"cluster": {"switcher": {"solver": solver}}}))
                .unwrap_err()
                .to_string();
            assert!(e.contains(want), "{solver}: {e}");
        }
        assert!(validate_config_value(
            &json!({"cluster": {"switcher": {"solver": null}}})
        )
        .is_err());

        let bad = SolverConfig {
            margin_up: f64::NAN,
            ..SolverConfig::default()
        };
        assert!(bad.validate().is_err());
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
                "min_group_size": 2,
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
        assert_eq!(sw.min_group_size, 2);
        let bad_min = validate_config_value(&json!({
            "backends": four_backends(),
            "cluster": {"switcher": {"min_group_size": 3}},
        }));
        assert!(bad_min.is_err(), "min_group_size=3 must be rejected");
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
        for k in ["hold_s", "tp2_floor_mib", "min_group_size", "groups"] {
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

    #[test]
    fn test_idle_sleep_config_validation() {
        let valid = json!({
            "backends": [
                {"name": "S1", "url": "http://127.0.0.1:11311", "box": "studio1"},
                {"name": "S2", "url": "http://10.254.12.2:11312", "box": "studio2"},
                {"name": "S3", "url": "http://10.254.13.3:11313", "box": "studio3"}
            ],
            "display": {"enabled": true, "nodes": ["studio1", "studio2", "studio3"]},
            "cluster": {
                "enabled": true,
                "idle_sleep": {
                    "enabled": true, "idle_timeout_s": 600, "drain_timeout_s": 20,
                    "wake_timeout_s": 45, "poll_interval_s": 5,
                    "broadcast_addr": "192.168.86.255", "wake_on_request": true,
                    "nodes": {
                        "S2": {"lan_ip": "192.168.86.124", "mac": "7c:d6:2c:06:47:e5", "ssh_host": "studio2"},
                        "S3": {"lan_ip": "192.168.86.103", "mac": "c6:f2:6a:26:e7:5b", "alt_macs": ["7c:d6:2c:0a:9d:14"], "wake_port": 22}
                    }
                }
            }
        });
        let cfg = validate_config_value(&valid).expect("valid idle_sleep config");
        assert!(cfg.cluster.idle_sleep.enabled && !cfg.cluster.idle_sleep.allow_without_latch_guard);
        assert_eq!(cfg.cluster.idle_sleep.idle_timeout_s, 600.0);
        assert_eq!(cfg.cluster.idle_sleep.broadcast_addr.as_deref(), Some("192.168.86.255"));
        assert_eq!((cfg.cluster.idle_sleep.nodes.len(), cfg.cluster.idle_sleep.nodes["S3"].alt_macs.len()), (2, 1));

        let check_err = |mutate: fn(&mut Value), needle: &str| {
            let mut v = valid.clone();
            mutate(&mut v);
            let err = validate_config_value(&v).unwrap_err();
            assert!(err.0.contains(needle), "expected {needle:?}, got: {}", err.0);
        };
        check_err(|v| v["display"]["enabled"] = json!(false), "display.enabled");
        check_err(|v| v["display"]["nodes"] = json!(["studio1", "studio2"]), "display.nodes");
        check_err(|v| v["cluster"]["idle_sleep"]["bogus"] = json!(1), "cluster.idle_sleep.bogus");
        check_err(|v| v["cluster"]["idle_sleep"]["nodes"]["S2"]["extra"] = json!(true), "cluster.idle_sleep.nodes.S2.extra");
        check_err(|v| v["cluster"]["idle_sleep"]["nodes"]["S2"]["mac"] = json!("not-a-mac"), "mac");
        check_err(|v| v["cluster"]["idle_sleep"]["nodes"]["S2"]["ssh_host"] = json!("-oProxyCommand=bad"), "ssh_host");
        check_err(|v| {
            v["backends"][0]["url"] = json!("http://10.254.11.1:11311");
            v["cluster"]["idle_sleep"]["nodes"]["S1"] = json!({"lan_ip": "192.168.86.111", "mac": "7c:d6:2c:0c:82:2f"});
        }, "leave at least one backend awake");
        check_err(|v| {
            v["cluster"]["idle_sleep"]["nodes"] = json!({"S1": {"lan_ip": "192.168.86.111", "mac": "7c:d6:2c:0c:82:2f"}});
        }, "loopback");
        check_err(|v| v["cluster"]["idle_sleep"]["wake_timeout_s"] = json!(10), "wake_timeout_s");
        check_err(|v| {
            v["cluster"]["idle_sleep"]["nodes"]["S9"] = json!({"lan_ip": "192.168.86.199", "mac": "7c:d6:2c:0c:82:99"});
        }, "does not match");

        let mut opt_in = valid.clone();
        opt_in["display"]["enabled"] = json!(false);
        opt_in["cluster"]["idle_sleep"]["allow_without_latch_guard"] = json!(true);
        assert!(validate_config_value(&opt_in).is_ok());
    }

    #[test]
    fn mixed_min_group_size_requires_matching_configured_group() {
        let config = |groups: serde_json::Value| {
            validate_config_value(&json!({
                "backends": [
                    {"name": "S1", "url": "http://127.0.0.1:11311", "box": "studio1"},
                    {"name": "S2", "url": "http://127.0.0.1:11312", "box": "studio2"}
                ],
                "cluster": {"switcher": {"mixed_min_group_size": 2, "groups": groups}}
            }))
        };
        assert!(config(json!({})).is_err());
        let cfg = config(json!({"P12": {"members": ["S1", "S2"], "coordinator": "10.0.0.1:11442"}}))
            .expect("a pair group satisfies the mixed floor");
        assert_eq!(cfg.cluster.switcher.mixed_min_group_size, 2);
        assert_eq!(cfg.cluster.switcher.min_group_size, 1);
    }

    #[test]
    fn min_group_size_requires_matching_configured_group() {
        let backends = json!([
            {"name": "S1", "url": "http://127.0.0.1:11311", "box": "studio1"},
            {"name": "S2", "url": "http://127.0.0.1:11312", "box": "studio2"},
            {"name": "S3", "url": "http://127.0.0.1:11313", "box": "studio3"},
            {"name": "S4", "url": "http://127.0.0.1:11314", "box": "studio4"}
        ]);
        // min_group_size = 2 without groups -> rejected
        assert!(validate_config_value(&json!({
            "backends": backends,
            "cluster": {"switcher": {"min_group_size": 2}}
        }))
        .is_err());
        // min_group_size = 2 with T4-only groups -> rejected
        assert!(validate_config_value(&json!({
            "backends": backends,
            "cluster": {"switcher": {
                "min_group_size": 2,
                "groups": {"T4": {"members": ["S1", "S2", "S3", "S4"], "coordinator": "10.0.0.1:11440"}}
            }}
        }))
        .is_err());
        // min_group_size = 4 with pairs-only groups -> rejected
        assert!(validate_config_value(&json!({
            "backends": backends,
            "cluster": {"switcher": {
                "min_group_size": 4,
                "groups": {"P12": {"members": ["S1", "S2"], "coordinator": "10.0.0.1:11442"}}
            }}
        }))
        .is_err());
        // min_group_size = 2 with P12 + T4 -> accepted
        assert!(validate_config_value(&json!({
            "backends": backends,
            "cluster": {"switcher": {
                "min_group_size": 2,
                "groups": {
                    "P12": {"members": ["S1", "S2"], "coordinator": "10.0.0.1:11442"},
                    "T4": {"members": ["S1", "S2", "S3", "S4"], "coordinator": "10.0.0.1:11440"}
                }
            }}
        }))
        .is_ok());
    }
}
