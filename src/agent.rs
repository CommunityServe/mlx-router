//! Native node telemetry agent (`mlx-router agent`).
//!
//! Reports one host's GPU utilization, CPU load, unified memory usage, whole-board power (watts),
//! GPU temperature, hardware identity (`chip`, `cpu_cores`, `gpu_cores`, `mem_total_gb`), local
//! `/metrics.json` token rates, TP worker role, and optional Latch lease status to an `mlx-router`
//! server's `POST /ingest` endpoint every second.

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http::{header, Method, Request};
use http_body_util::{BodyExt, Full, Limited};
use hyper_util::rt::TokioIo;
use serde_json::{json, Map, Value};
use tokio::net::TcpStream;

use crate::hw::{local_hardware, normalize_hostname, short_hostname};
use crate::sampler::Rates;
use crate::types::RdmaPortTopology;
use crate::util::{expand_tilde, parse_http_url, read_secret_file};

const DEFAULT_INTERVAL_S: f64 = 1.0;
const DEFAULT_METRICS_URL: &str = "http://127.0.0.1:11234/metrics.json";
const DEFAULT_KEY_FILE: &str = "~/.pxt_ingest_key";
const TEMP_POLL_S: f64 = 10.0;
const TEMP_STALE_S: f64 = 60.0;
const LATCH_POLL_S: f64 = 5.0;
const LATCH_STALE_S: f64 = 30.0;
const LATCH_MISSING_BACKOFF_S: f64 = 60.0;
const RDMA_POLL_S: f64 = 5.0;
const RDMA_STALE_S: f64 = 20.0;
const RDMA_MISSING_BACKOFF_S: f64 = 60.0;
const TP_POLL_S: f64 = 5.0;
const REFUSAL_LOG_S: f64 = 60.0;
const MAX_HTTP_BODY_BYTES: usize = 2 * 1024 * 1024;
const WATTS_MAX: f64 = 1000.0;

/// Parsed CLI options for `mlx-router agent`.
#[derive(Debug, Clone, PartialEq)]
pub struct AgentArgs {
    pub router: String,
    pub name: String,
    pub key_file: Option<PathBuf>,
    pub metrics: Option<String>,
    pub interval_s: f64,
    pub once: bool,
    pub dry_run: bool,
}

impl AgentArgs {
    pub const USAGE: &'static str = "Usage: mlx-router agent --router URL [--name NODE] [--key-file PATH] [--metrics URL|none] [--interval S] [--once] [--dry-run]";

    pub fn try_parse_from<I, T>(iter: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString>,
    {
        let mut it = iter.into_iter().map(Into::into);
        let mut router: Option<String> = None;
        let mut name: Option<String> = None;
        let mut key_file: Option<PathBuf> = None;
        let mut metrics: Option<String> = Some(DEFAULT_METRICS_URL.to_string());
        let mut interval_s: f64 = DEFAULT_INTERVAL_S;
        let mut once = false;
        let mut dry_run = false;

        while let Some(arg) = it.next() {
            let s = arg.to_string_lossy();
            match s.as_ref() {
                "-h" | "--help" => return Err("__HELP__".to_string()),
                "--router" | "--board" => {
                    let val = it.next().ok_or_else(|| format!("missing value for {s}"))?;
                    router = Some(val.to_string_lossy().into_owned());
                }
                "--name" => {
                    let val = it.next().ok_or_else(|| "missing value for --name".to_string())?;
                    name = Some(val.to_string_lossy().into_owned());
                }
                "--key-file" => {
                    let val = it
                        .next()
                        .ok_or_else(|| "missing value for --key-file".to_string())?;
                    key_file = Some(PathBuf::from(val));
                }
                "--metrics" => {
                    let val = it
                        .next()
                        .ok_or_else(|| "missing value for --metrics".to_string())?;
                    let v = val.to_string_lossy().into_owned();
                    if v.eq_ignore_ascii_case("none") || v.trim().is_empty() {
                        metrics = None;
                    } else {
                        metrics = Some(v);
                    }
                }
                "--no-metrics" => {
                    metrics = None;
                }
                "--interval" => {
                    let val = it
                        .next()
                        .ok_or_else(|| "missing value for --interval".to_string())?;
                    let parsed: f64 = val
                        .to_string_lossy()
                        .parse()
                        .map_err(|_| format!("invalid --interval: {}", val.to_string_lossy()))?;
                    if !parsed.is_finite() || parsed < 0.2 {
                        return Err("--interval must be a finite number >= 0.2".to_string());
                    }
                    interval_s = parsed;
                }
                "--once" => once = true,
                "--dry-run" => dry_run = true,
                other => {
                    if let Some(val) = other
                        .strip_prefix("--router=")
                        .or_else(|| other.strip_prefix("--board="))
                    {
                        router = Some(val.to_string());
                    } else if let Some(val) = other.strip_prefix("--name=") {
                        name = Some(val.to_string());
                    } else if let Some(val) = other.strip_prefix("--key-file=") {
                        key_file = Some(PathBuf::from(val));
                    } else if let Some(val) = other.strip_prefix("--metrics=") {
                        if val.eq_ignore_ascii_case("none") || val.trim().is_empty() {
                            metrics = None;
                        } else {
                            metrics = Some(val.to_string());
                        }
                    } else if let Some(val) = other.strip_prefix("--interval=") {
                        let parsed: f64 = val
                            .parse()
                            .map_err(|_| format!("invalid --interval: {val}"))?;
                        if !parsed.is_finite() || parsed < 0.2 {
                            return Err("--interval must be a finite number >= 0.2".to_string());
                        }
                        interval_s = parsed;
                    } else {
                        return Err(format!("unexpected argument: {other}"));
                    }
                }
            }
        }

        let router = match router {
            Some(r) => {
                parse_http_url(&r)
                    .map_err(|e| format!("invalid --router URL {r:?}: {e}"))?;
                r.trim_end_matches('/').to_string()
            }
            None if dry_run => "http://127.0.0.1:11234".to_string(),
            None => return Err("--router URL is required".to_string()),
        };

        if let Some(ref m) = metrics {
            parse_http_url(m).map_err(|e| format!("invalid --metrics URL {m:?}: {e}"))?;
        }

        let node_name = match name {
            Some(explicit) => {
                if !is_valid_node_name(&explicit) {
                    return Err(
                        "--name must be 1-16 characters of a-z, 0-9, ., _, -".to_string(),
                    );
                }
                explicit
            }
            None => default_node_name()?,
        };

        Ok(Self {
            router,
            name: node_name,
            key_file,
            metrics,
            interval_s,
            once,
            dry_run,
        })
    }
}

pub fn is_valid_node_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 16
        && name
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
}

pub fn sanitize_node_name(raw: &str) -> Option<String> {
    let base = short_hostname(raw).or_else(|| normalize_hostname(raw))?;
    let cleaned: String = base
        .to_ascii_lowercase()
        .chars()
        .map(|c| {
            if matches!(c, 'a'..='z' | '0'..='9' | '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .take(16)
        .collect();
    let trimmed = cleaned.trim_matches('-').to_string();
    if is_valid_node_name(&trimmed) {
        Some(trimmed)
    } else {
        None
    }
}

fn default_node_name() -> Result<String, String> {
    if let Some(ref host) = local_hardware().hostname {
        if let Some(name) = sanitize_node_name(host) {
            return Ok(name);
        }
    }
    Err("could not derive --name from local hostname; pass --name explicitly".to_string())
}

fn resolve_ingest_key(args: &AgentArgs) -> Result<Option<String>, String> {
    if let Some(ref path) = args.key_file {
        let p_str = path.to_string_lossy();
        let key = read_secret_file(Some(&p_str))
            .map_err(|e| format!("failed to read --key-file {}: {e}", path.display()))?
            .ok_or_else(|| format!("--key-file {} is empty", path.display()))?;
        if key.len() < 16 {
            return Err(format!(
                "key in {} is shorter than 16 characters",
                path.display()
            ));
        }
        return Ok(Some(key));
    }
    if let Ok(env_key) = std::env::var("MLX_ROUTER_INGEST_KEY") {
        let trimmed = env_key.trim().to_string();
        if !trimmed.is_empty() {
            if trimmed.len() < 16 {
                return Err("MLX_ROUTER_INGEST_KEY is shorter than 16 characters".to_string());
            }
            return Ok(Some(trimmed));
        }
    }
    let default_path = expand_tilde(DEFAULT_KEY_FILE);
    if default_path.exists() {
        let p_str = default_path.to_string_lossy();
        let key = read_secret_file(Some(&p_str))
            .map_err(|e| format!("failed to read {}: {e}", default_path.display()))?
            .ok_or_else(|| format!("{} is empty", default_path.display()))?;
        if key.len() < 16 {
            return Err(format!(
                "key in {} is shorter than 16 characters",
                default_path.display()
            ));
        }
        return Ok(Some(key));
    }
    Ok(None)
}

#[inline]
fn unix_now_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[inline]
fn round1(v: f64) -> f64 {
    let r = (v * 10.0).round() / 10.0;
    if r == 0.0 { 0.0 } else { r }
}

// ---------------------------------------------------------------------------
// macOS AppleSMC (IOKit) + Mach CPU ticks + ioreg GPU % + vm_stat memory
// ---------------------------------------------------------------------------

#[cfg(target_os = "macos")]
mod platform {
    use super::*;
    use std::ffi::c_void;
    use std::sync::OnceLock;

    const SMC_READ_KEYINFO: u8 = 9;
    const SMC_READ_BYTES: u8 = 5;
    const SMC_KERNEL_INDEX: u32 = 2;
    const HOST_CPU_LOAD_INFO: i32 = 3;

    const POWER_KEYS: &[&str] = &["PD0R", "PSTR"];
    const GPU_TEMP_KEYS: &[&str] = &[
        "Tg05", "Tg0D", "Tg0L", "Tg0T", "Tg0f", "Tg0j", "Tg0d", "Tg0P", "Tg0t", "Tg1D", "Tg1L",
        "Tg1T", "Tg0b", "Tg0X",
    ];

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct SmcVers {
        pub major: u8,
        pub minor: u8,
        pub build: u8,
        pub reserved: u8,
        pub release: u16,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct SmcPLimit {
        pub version: u16,
        pub length: u16,
        pub cpu: u32,
        pub gpu: u32,
        pub mem: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct SmcKeyInfo {
        pub size: u32,
        pub data_type: u32,
        pub attr: u8,
    }

    /// AppleSMC kernel call structure (80 bytes on macOS arm64 / x86_64).
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct SmcKeyData {
        pub key: u32,
        pub vers: SmcVers,
        pub plimit: SmcPLimit,
        pub info: SmcKeyInfo,
        pub result: u8,
        pub status: u8,
        pub data8: u8,
        pub data32: u32,
        pub bytes: [u8; 32],
    }

    #[link(name = "IOKit", kind = "framework")]
    extern "C" {
        fn IOServiceMatching(name: *const std::ffi::c_char) -> *mut c_void;
        fn IOServiceGetMatchingServices(
            main_port: u32,
            matching: *mut c_void,
            existing: *mut u32,
        ) -> i32;
        fn IOIteratorNext(iterator: u32) -> u32;
        fn IOServiceOpen(service: u32, owning_task: u32, conn_type: u32, connect: *mut u32) -> i32;
        fn IOServiceClose(connect: u32) -> i32;
        fn IOObjectRelease(object: u32) -> i32;
        fn IOConnectCallStructMethod(
            connection: u32,
            selector: u32,
            input_struct: *const c_void,
            input_struct_cnt: usize,
            output_struct: *mut c_void,
            output_struct_cnt: *mut usize,
        ) -> i32;
    }

    extern "C" {
        static mach_task_self_: u32;
        fn mach_host_self() -> u32;
        fn host_statistics(
            host_priv: u32,
            flavor: i32,
            host_info_out: *mut u32,
            host_info_out_cnt: *mut u32,
        ) -> i32;
    }

    fn fourcc(key: &str) -> Option<u32> {
        let b = key.as_bytes();
        if b.len() != 4 {
            return None;
        }
        Some(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub(super) struct SmcClient {
        conn: Option<u32>,
        power_key: Option<&'static str>,
        temp_keys: Option<Vec<&'static str>>,
    }

    impl SmcClient {
        pub(super) fn new() -> Self {
            Self {
                conn: None,
                power_key: None,
                temp_keys: None,
            }
        }

        fn ensure_open(&mut self) -> Option<u32> {
            if let Some(c) = self.conn {
                return Some(c);
            }
            // SAFETY: Standard macOS IOKit service lookup/open with checked return codes and
            // balanced IOObjectRelease calls for every acquired iterator and service handle.
            unsafe {
                let matching = IOServiceMatching(c"AppleSMC".as_ptr());
                if matching.is_null() {
                    return None;
                }
                let mut iter: u32 = 0;
                if IOServiceGetMatchingServices(0, matching, &mut iter) != 0 {
                    return None;
                }
                let device = IOIteratorNext(iter);
                IOObjectRelease(iter);
                if device == 0 {
                    return None;
                }
                let mut conn: u32 = 0;
                let status = IOServiceOpen(device, mach_task_self_, 0, &mut conn);
                IOObjectRelease(device);
                if status == 0 && conn != 0 {
                    self.conn = Some(conn);
                    Some(conn)
                } else {
                    None
                }
            }
        }

        fn close(&mut self) {
            if let Some(c) = self.conn.take() {
                // SAFETY: `c` was returned by `IOServiceOpen` and is only closed once.
                unsafe {
                    IOServiceClose(c);
                }
            }
        }

        fn call(&mut self, request: &SmcKeyData) -> Option<SmcKeyData> {
            let conn = self.ensure_open()?;
            let mut out = SmcKeyData::default();
            let mut out_size = std::mem::size_of::<SmcKeyData>();
            // SAFETY: `request` and `out` are valid 80-byte `SmcKeyData` structs matching
            // AppleSMC's kernel ABI.
            let rc = unsafe {
                IOConnectCallStructMethod(
                    conn,
                    SMC_KERNEL_INDEX,
                    (request as *const SmcKeyData).cast::<c_void>(),
                    std::mem::size_of::<SmcKeyData>(),
                    (&mut out as *mut SmcKeyData).cast::<c_void>(),
                    &mut out_size,
                )
            };
            if rc == 0 && out.result == 0 {
                Some(out)
            } else {
                None
            }
        }

        pub(super) fn read_float(&mut self, key: &str) -> Option<f64> {
            let code = fourcc(key)?;
            let mut req = SmcKeyData {
                key: code,
                data8: SMC_READ_KEYINFO,
                ..SmcKeyData::default()
            };
            let info = match self.call(&req) {
                Some(i) => i,
                None => {
                    self.close();
                    return None;
                }
            };
            let type_bytes = info.info.data_type.to_be_bytes();
            if &type_bytes != b"flt " || info.info.size != 4 {
                return None;
            }
            req.data8 = SMC_READ_BYTES;
            req.info.size = info.info.size;
            let data = match self.call(&req) {
                Some(d) => d,
                None => {
                    self.close();
                    return None;
                }
            };
            let val = f32::from_le_bytes([
                data.bytes[0],
                data.bytes[1],
                data.bytes[2],
                data.bytes[3],
            ]) as f64;
            if val.is_finite() { Some(val) } else { None }
        }

        pub(super) fn read_watts(&mut self) -> Option<f64> {
            if let Some(k) = self.power_key {
                if let Some(v) = self.read_float(k) {
                    if v > 0.0 && v <= WATTS_MAX {
                        return Some(v);
                    }
                }
                self.power_key = None;
            }
            for &k in POWER_KEYS {
                if let Some(v) = self.read_float(k) {
                    if v > 0.0 && v <= WATTS_MAX {
                        self.power_key = Some(k);
                        return Some(v);
                    }
                }
            }
            None
        }

        pub(super) fn read_gpu_temp(&mut self) -> Option<f64> {
            if self.temp_keys.is_none() {
                let mut found = Vec::new();
                for &k in GPU_TEMP_KEYS {
                    if let Some(v) = self.read_float(k) {
                        if (10.0..=130.0).contains(&v) {
                            found.push(k);
                        }
                    }
                }
                self.temp_keys = Some(found);
            }
            let keys = self.temp_keys.clone().unwrap_or_default();
            if keys.is_empty() {
                return None;
            }
            let mut sum = 0.0;
            let mut count = 0usize;
            for k in keys {
                if let Some(v) = self.read_float(k) {
                    if (10.0..=130.0).contains(&v) {
                        sum += v;
                        count += 1;
                    }
                }
            }
            if count > 0 {
                Some(round1(sum / count as f64))
            } else {
                None
            }
        }
    }

    impl Drop for SmcClient {
        fn drop(&mut self) {
            self.close();
        }
    }

    static HOST_PORT: OnceLock<u32> = OnceLock::new();

    fn host_port() -> u32 {
        // SAFETY: `mach_host_self()` is cached once so its send right is never leaked.
        *HOST_PORT.get_or_init(|| unsafe { mach_host_self() })
    }

    pub(super) fn read_cpu_ticks() -> Option<[u64; 4]> {
        let mut buf = [0u32; 4];
        let mut count: u32 = 4;
        // SAFETY: `buf` has 4 `u32` slots matching `HOST_CPU_LOAD_INFO_COUNT = 4`.
        let rc = unsafe { host_statistics(host_port(), HOST_CPU_LOAD_INFO, buf.as_mut_ptr(), &mut count) };
        if rc != 0 || count < 4 {
            return None;
        }
        Some([buf[0] as u64, buf[1] as u64, buf[2] as u64, buf[3] as u64])
    }

    pub(super) fn read_gpu_percent() -> Option<f64> {
        let out = Command::new("/usr/sbin/ioreg")
            .args(["-r", "-d", "1", "-c", "IOAccelerator"])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&out.stdout);
        parse_ioreg_gpu_util(&text)
    }

    static TOTAL_MEM_BYTES: OnceLock<Option<u64>> = OnceLock::new();

    fn total_mem_bytes() -> Option<u64> {
        *TOTAL_MEM_BYTES.get_or_init(|| {
            let out = Command::new("/usr/sbin/sysctl")
                .args(["-n", "hw.memsize"])
                .output()
                .ok()?;
            if !out.status.success() {
                return None;
            }
            String::from_utf8_lossy(&out.stdout).trim().parse::<u64>().ok()
        })
    }

    pub(super) fn read_memory() -> (Option<f64>, Option<f64>) {
        let Some(total_bytes) = total_mem_bytes() else {
            return (None, None);
        };
        let total_gb = total_bytes as f64 / 1_073_741_824.0;
        let out = match Command::new("/usr/bin/vm_stat").output() {
            Ok(o) if o.status.success() => o,
            _ => return (None, Some(total_gb)),
        };
        let text = String::from_utf8_lossy(&out.stdout);
        let used_gb = parse_vm_stat(&text, total_bytes);
        (used_gb, Some(total_gb))
    }
}

#[cfg(not(target_os = "macos"))]
mod platform {
    use super::*;

    pub(super) struct SmcClient;

    impl SmcClient {
        pub(super) fn new() -> Self {
            Self
        }
        pub(super) fn read_watts(&mut self) -> Option<f64> {
            read_nvidia_smi().and_then(|s| s.watts)
        }
        pub(super) fn read_gpu_temp(&mut self) -> Option<f64> {
            read_nvidia_smi()
                .and_then(|s| s.temp)
                .or_else(read_linux_thermal_temp)
        }
    }

    struct NvidiaSample {
        gpu_pct: Option<f64>,
        watts: Option<f64>,
        temp: Option<f64>,
    }

    fn read_nvidia_smi() -> Option<NvidiaSample> {
        let out = Command::new("nvidia-smi")
            .args([
                "--query-gpu=utilization.gpu,power.draw,temperature.gpu",
                "--format=csv,noheader,nounits",
            ])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let line = String::from_utf8_lossy(&out.stdout)
            .lines()
            .next()?
            .to_string();
        let parts: Vec<&str> = line.split(',').map(str::trim).collect();
        if parts.len() < 3 {
            return None;
        }
        let gpu_pct = parts[0].parse::<f64>().ok().filter(|v| v.is_finite());
        let watts = parts[1]
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v > 0.0 && *v <= WATTS_MAX);
        let temp = parts[2]
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && (10.0..=130.0).contains(v));
        Some(NvidiaSample {
            gpu_pct,
            watts,
            temp,
        })
    }

    fn read_linux_thermal_temp() -> Option<f64> {
        let entries = std::fs::read_dir("/sys/class/thermal").ok()?;
        let mut best: Option<f64> = None;
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.starts_with("thermal_zone") {
                continue;
            }
            let raw = std::fs::read_to_string(entry.path().join("temp")).ok();
            if let Some(t) = raw.and_then(|s| s.trim().parse::<f64>().ok()) {
                let c = if t > 1000.0 { t / 1000.0 } else { t };
                if (10.0..=130.0).contains(&c) {
                    best = Some(best.map_or(c, |b| b.max(c)));
                }
            }
        }
        best.map(round1)
    }

    pub(super) fn read_cpu_ticks() -> Option<[u64; 4]> {
        let text = std::fs::read_to_string("/proc/stat").ok()?;
        let line = text.lines().next()?;
        let nums: Vec<u64> = line
            .split_whitespace()
            .skip(1)
            .filter_map(|s| s.parse::<u64>().ok())
            .collect();
        if nums.len() < 4 {
            return None;
        }
        let user = nums[0];
        let nice = nums[1];
        let system = nums[2]
            .saturating_add(*nums.get(5).unwrap_or(&0))
            .saturating_add(*nums.get(6).unwrap_or(&0))
            .saturating_add(*nums.get(7).unwrap_or(&0));
        let idle = nums[3].saturating_add(*nums.get(4).unwrap_or(&0));
        Some([user, system, idle, nice])
    }

    pub(super) fn read_gpu_percent() -> Option<f64> {
        read_nvidia_smi().and_then(|s| s.gpu_pct)
    }

    pub(super) fn read_memory() -> (Option<f64>, Option<f64>) {
        let Ok(text) = std::fs::read_to_string("/proc/meminfo") else {
            return (None, None);
        };
        let mut total_kb: Option<f64> = None;
        let mut avail_kb: Option<f64> = None;
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                total_kb = rest.split_whitespace().next().and_then(|s| s.parse().ok());
            } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
                avail_kb = rest.split_whitespace().next().and_then(|s| s.parse().ok());
            }
        }
        let total_gb = total_kb.map(|kb| kb / (1024.0 * 1024.0));
        let used_gb = match (total_kb, avail_kb) {
            (Some(t), Some(a)) if t >= a => Some((t - a) / (1024.0 * 1024.0)),
            _ => None,
        };
        (used_gb, total_gb)
    }
}

// ---------------------------------------------------------------------------
// Parsers & Watches
// ---------------------------------------------------------------------------

pub fn parse_ioreg_gpu_util(text: &str) -> Option<f64> {
    let needle = "\"Device Utilization %\"";
    let pos = text.find(needle)?;
    let after = &text[pos + needle.len()..];
    let eq = after.find('=')?;
    let rhs = after[eq + 1..].trim_start();
    let digits: String = rhs.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    let val: f64 = digits.parse().ok()?;
    if (0.0..=100.0).contains(&val) {
        Some(val)
    } else {
        None
    }
}

pub fn parse_vm_stat(text: &str, total_bytes: u64) -> Option<f64> {
    let page_marker = "page size of ";
    let p_idx = text.find(page_marker)?;
    let p_rest = &text[p_idx + page_marker.len()..];
    let p_digits: String = p_rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    let page_size: u64 = p_digits.parse().ok()?;
    if page_size == 0 {
        return None;
    }

    let mut spare_pages: u64 = 0;
    for line in text.lines() {
        let Some(rest) = line.strip_prefix("Pages ") else {
            continue;
        };
        let Some((label, rhs)) = rest.split_once(':') else {
            continue;
        };
        if matches!(
            label.trim(),
            "free" | "inactive" | "speculative" | "purgeable"
        ) {
            let digits: String = rhs
                .trim()
                .trim_end_matches('.')
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect();
            if let Ok(n) = digits.parse::<u64>() {
                spare_pages = spare_pages.saturating_add(n);
            }
        }
    }
    let spare_bytes = spare_pages.saturating_mul(page_size);
    let used_bytes = total_bytes.saturating_sub(spare_bytes);
    Some(used_bytes as f64 / 1_073_741_824.0)
}

pub fn parse_gpu_temp_text(text: &str) -> Option<f64> {
    let idx = text.find("GPU")?;
    let after = text[idx + 3..].trim_start();
    let num_str: String = after
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    if num_str.is_empty() {
        return None;
    }
    let rest = after[num_str.len()..].trim_start();
    if !rest.starts_with("°C") && !rest.starts_with("\u{00b0}C") {
        return None;
    }
    let val: f64 = num_str.parse().ok()?;
    if val.is_finite() && (10.0..=130.0).contains(&val) {
        Some(val)
    } else {
        None
    }
}

pub fn parse_latch_view(text: &str) -> Option<Value> {
    let doc: Value = serde_json::from_str(text).ok()?;
    let obj = doc.as_object()?;
    type LatchTaskMeta<'a> = (Option<&'a Map<String, Value>>, Option<&'a str>);
    let mut task_meta: HashMap<String, LatchTaskMeta<'_>> = HashMap::new();
    if let Some(tasks) = obj.get("tasks").and_then(Value::as_array) {
        for t in tasks.iter().take(64) {
            let Some(to) = t.as_object() else {
                continue;
            };
            let Some(id) = to.get("id").and_then(Value::as_str).filter(|s| !s.is_empty()) else {
                continue;
            };
            let reqs = to
                .get("task")
                .and_then(|inner| inner.get("requirements"))
                .and_then(Value::as_object);
            let waiting = to
                .get("waitingFor")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if reqs.is_some() || waiting.is_some() {
                task_meta.insert(id.to_string(), (reqs, waiting));
            }
        }
    }
    let mut jobs = Vec::new();
    if let Some(arr) = obj.get("jobs").and_then(Value::as_array) {
        for j in arr {
            if jobs.len() >= 8 {
                break;
            }
            let Some(jo) = j.as_object() else {
                continue;
            };
            if jo.get("complete").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            let Some(name) = jo
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let state = jo
                .get("state")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("running");
            let mut item = Map::new();
            item.insert("name".into(), json!(name.chars().take(120).collect::<String>()));
            item.insert("state".into(), json!(state.chars().take(32).collect::<String>()));
            if let Some(cls) = jo
                .get("classification")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                item.insert(
                    "classification".into(),
                    json!(cls.chars().take(32).collect::<String>()),
                );
            }
            if let Some(pid) = jo.get("pid").and_then(Value::as_u64).filter(|&p| p > 0) {
                item.insert("pid".into(), json!(pid));
            }
            if let Some(elapsed) = jo
                .get("elapsedSeconds")
                .and_then(Value::as_f64)
                .filter(|e| e.is_finite() && *e >= 0.0)
            {
                item.insert("elapsed_s".into(), json!(round1(elapsed)));
            }
            let task_info = jo
                .get("jobID")
                .and_then(Value::as_str)
                .and_then(|id| task_meta.get(id).copied());
            if let Some((Some(reqs), _)) = task_info {
                if let Some(gpu) = reqs.get("gpu").and_then(Value::as_bool) {
                    item.insert("gpu".into(), json!(gpu));
                }
                if let Some(cores) = reqs
                    .get("cpuCores")
                    .and_then(Value::as_u64)
                    .filter(|&c| c > 0)
                {
                    item.insert("cpu_cores".into(), json!(cores));
                }
                if let Some(mem) = reqs
                    .get("memoryMiB")
                    .and_then(Value::as_u64)
                    .filter(|&m| m > 0)
                {
                    item.insert("memory_mib".into(), json!(mem));
                }
                if let Some(mode) = reqs
                    .get("mode")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    item.insert("mode".into(), json!(mode.chars().take(32).collect::<String>()));
                }
            }
            let blocked_by = jo
                .get("blockedBy")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| task_info.and_then(|(_, w)| w));
            if let Some(reason) = blocked_by {
                item.insert(
                    "blocked_by".into(),
                    json!(reason.chars().take(120).collect::<String>()),
                );
            }
            jobs.push(Value::Object(item));
        }
    }
    let process_latch = obj
        .get("processLatch")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(32).collect::<String>());
    let isolated = obj
        .get("isolatedTaskRunning")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let gpu_reserved = obj
        .get("capacity")
        .and_then(|c| c.get("gpuReserved"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Some(json!({
        "process_latch": process_latch,
        "isolated": isolated,
        "gpu_reserved": gpu_reserved,
        "jobs": jobs,
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TpRole {
    pub worker: bool,
    pub follows: Option<String>,
}

pub fn tp_role(commands: &[String], self_name: &str) -> TpRole {
    for line in commands {
        let mut parts = line.split_whitespace();
        let Some(cmd0) = parts.next() else {
            continue;
        };
        let Some(cmd1) = parts.next() else {
            continue;
        };
        if !cmd0.contains("mlx-serve") || cmd1 != "worker" {
            continue;
        }
        let mut follows: Option<String> = None;
        let tokens: Vec<&str> = line.split_whitespace().collect();
        for pair in tokens.windows(2) {
            if pair[0] == "--coordinator" {
                let host = pair[1].split(':').next().unwrap_or("");
                let octets: Vec<&str> = host.split('.').collect();
                if octets.len() == 4 && octets[0] == "10" && octets[1] == "254" {
                    if let Ok(last) = octets[3].parse::<u8>() {
                        follows = Some(format!("studio{last}"));
                    }
                }
            }
        }
        if follows.as_deref() == Some(self_name) {
            continue;
        }
        return TpRole {
            worker: true,
            follows,
        };
    }
    TpRole {
        worker: false,
        follows: None,
    }
}

fn process_commands() -> Option<Vec<String>> {
    let out = Command::new("ps").args(["-Ao", "command"]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    Some(
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .map(ToString::to_string)
            .collect(),
    )
}

struct TpWatch {
    name: String,
    role: TpRole,
    next: f64,
}

impl TpWatch {
    fn new(name: String) -> Self {
        Self {
            name,
            role: TpRole {
                worker: false,
                follows: None,
            },
            next: 0.0,
        }
    }

    fn check(&mut self, now: f64, serving: bool) -> TpRole {
        if serving {
            return TpRole {
                worker: false,
                follows: None,
            };
        }
        if now >= self.next {
            self.next = now + TP_POLL_S;
            if let Some(lines) = process_commands() {
                self.role = tp_role(&lines, &self.name);
            }
        }
        self.role.clone()
    }
}

#[derive(Default)]
pub struct CpuLoad {
    prev: Option<[u64; 4]>,
}

impl CpuLoad {
    pub fn update(&mut self, cur: Option<[u64; 4]>) -> Option<f64> {
        let prev = self.prev;
        self.prev = cur;
        let (c, p) = (cur?, prev?);
        let user = c[0].wrapping_sub(p[0]) & 0xFFFF_FFFF;
        let system = c[1].wrapping_sub(p[1]) & 0xFFFF_FFFF;
        let idle = c[2].wrapping_sub(p[2]) & 0xFFFF_FFFF;
        let nice = c[3].wrapping_sub(p[3]) & 0xFFFF_FFFF;
        let busy = user + system + nice;
        let total = busy + idle;
        if total == 0 {
            None
        } else {
            Some(round1(100.0 * busy as f64 / total as f64))
        }
    }

    fn sample(&mut self) -> Option<f64> {
        self.update(platform::read_cpu_ticks())
    }
}

fn find_latch_bin() -> Option<PathBuf> {
    let home_latch = expand_tilde("~/.local/bin/latch");
    if home_latch.is_file() {
        return Some(home_latch);
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("latch");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

struct TempWatch {
    value: Option<f64>,
    at: Option<f64>,
    next_fallback: f64,
}

impl TempWatch {
    fn new() -> Self {
        Self {
            value: None,
            at: None,
            next_fallback: 0.0,
        }
    }

    fn check(&mut self, now: f64, smc: &mut platform::SmcClient) -> Option<f64> {
        if let Some(v) = smc.read_gpu_temp() {
            self.value = Some(v);
            self.at = Some(now);
            return Some(v);
        }
        if now >= self.next_fallback {
            self.next_fallback = now + TEMP_POLL_S;
            if let Some(bin) = find_latch_bin() {
                if let Ok(out) = Command::new(bin).arg("sensors").output() {
                    if out.status.success() {
                        if let Some(v) = parse_gpu_temp_text(&String::from_utf8_lossy(&out.stdout))
                        {
                            self.value = Some(v);
                            self.at = Some(now);
                        }
                    }
                }
            }
        }
        match (self.value, self.at) {
            (Some(v), Some(at)) if now - at <= TEMP_STALE_S => Some(v),
            _ => None,
        }
    }
}

struct LatchWatch {
    value: Option<Value>,
    at: Option<f64>,
    next: f64,
}

impl LatchWatch {
    fn new() -> Self {
        Self {
            value: None,
            at: None,
            next: 0.0,
        }
    }

    fn check(&mut self, now: f64) -> Option<Value> {
        if now >= self.next {
            let Some(bin) = find_latch_bin() else {
                self.next = now + LATCH_MISSING_BACKOFF_S;
                return None;
            };
            self.next = now + LATCH_POLL_S;
            if let Ok(out) = Command::new(bin).args(["view", "--json"]).output() {
                if out.status.success() {
                    if let Some(parsed) = parse_latch_view(&String::from_utf8_lossy(&out.stdout)) {
                        self.value = Some(parsed);
                        self.at = Some(now);
                    }
                }
            }
        }
        match (&self.value, self.at) {
            (Some(v), Some(at)) if now - at <= LATCH_STALE_S => Some(v.clone()),
            _ => None,
        }
    }
}

fn find_ibv_devinfo_bin() -> Option<PathBuf> {
    let sys_bin = PathBuf::from("/usr/bin/ibv_devinfo");
    if sys_bin.is_file() {
        return Some(sys_bin);
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("ibv_devinfo");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

fn find_ioreg_bin() -> Option<PathBuf> {
    let sys_bin = PathBuf::from("/usr/sbin/ioreg");
    if sys_bin.is_file() {
        return Some(sys_bin);
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("ioreg");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

/// Parse `ibv_devinfo` or `ibv_devinfo -v` stdout into `{ hca_id => normalized_port_state }`,
/// e.g. `"rdma_en2" => "active"`.
pub fn parse_ibv_devinfo(text: &str) -> BTreeMap<String, String> {
    parse_ibv_devinfo_verbose(text).0
}

/// Parse `ibv_devinfo -v` stdout into `(port_states, port_ipv4s)` keyed by `hca_id`.
/// IPv4 addresses are extracted from non-zero IPv4-mapped GID entries (`::ffff:a.b.c.d`).
pub fn parse_ibv_devinfo_verbose(
    text: &str,
) -> (BTreeMap<String, String>, BTreeMap<String, String>) {
    let mut ports = BTreeMap::new();
    let mut ipv4s = BTreeMap::new();
    let mut current_dev: Option<String> = None;
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if let Some(rest) = line.strip_prefix("hca_id:") {
            let dev = rest.trim();
            current_dev = if dev.is_empty() {
                None
            } else {
                Some(dev.to_string())
            };
            continue;
        }
        let Some(dev) = current_dev.as_ref() else {
            continue;
        };
        if let Some(rest) = line.strip_prefix("state:") {
            if let Some(tok) = rest.split_whitespace().next() {
                let norm = tok
                    .strip_prefix("PORT_")
                    .unwrap_or(tok)
                    .to_ascii_lowercase();
                if !norm.is_empty() {
                    ports.entry(dev.clone()).or_insert(norm);
                }
            }
            continue;
        }
        if line.starts_with("GID[") {
            if let Some(idx) = line.find("]:") {
                let gid_val = line[idx + 2..].trim();
                if let Some(v4_str) = gid_val
                    .strip_prefix("::ffff:")
                    .or_else(|| gid_val.strip_prefix("::FFFF:"))
                {
                    if let Ok(ip) = v4_str.parse::<std::net::Ipv4Addr>() {
                        if !ip.is_unspecified() {
                            ipv4s.entry(dev.clone()).or_insert_with(|| ip.to_string());
                        }
                    }
                }
            }
        }
    }
    (ports, ipv4s)
}

fn extract_ioreg_quoted_value<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let pat = format!("\"{key}\" = \"");
    let start = line.find(&pat)? + pat.len();
    let rest = &line[start..];
    let end = rest.find('"')?;
    let val = rest[..end].trim();
    (!val.is_empty()).then_some(val)
}

fn extract_ioreg_node_name(line: &str) -> Option<&str> {
    let start = line.find("+-o ")? + 4;
    let rest = &line[start..];
    let end = rest.find("  <class ").or_else(|| rest.find(" <class "))?;
    let name = rest[..end].trim();
    (!name.is_empty()).then_some(name)
}

/// Parse `ioreg -r -l -c IOThunderboltController` stdout into per-port Thunderbolt RDMA
/// hardware identities (`dev`, `local_uuid`, `remote_uuid`).
pub fn parse_ioreg_tb_topology(text: &str) -> Vec<RdmaPortTopology> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Section {
        Other,
        LocalNode,
        XDomainLink,
        EthernetInterface,
    }

    #[derive(Default)]
    struct PortAcc {
        rdma_dev: Option<String>,
        bsd_name: Option<String>,
        local_uuid: Option<String>,
        remote_uuid: Option<String>,
    }

    let flush = |acc: PortAcc, out: &mut Vec<RdmaPortTopology>| {
        let Some(local_uuid) = acc.local_uuid else {
            return;
        };
        let dev = acc
            .rdma_dev
            .or_else(|| acc.bsd_name.map(|b| format!("rdma_{b}")));
        let Some(dev) = dev else {
            return;
        };
        out.push(RdmaPortTopology {
            dev,
            local_uuid,
            remote_uuid: acc.remote_uuid,
            state: None,
            ipv4: None,
        });
    };

    let mut out = Vec::new();
    let mut current: Option<PortAcc> = None;
    let mut section = Section::Other;

    for line in text.lines() {
        if line.starts_with("+-o ") {
            if let Some(prev) = current.take() {
                flush(prev, &mut out);
            }
            current = Some(PortAcc::default());
            section = Section::Other;
            continue;
        }
        let Some(acc) = current.as_mut() else {
            continue;
        };
        if line.contains("+-o ") && line.contains("<class ") {
            if line.contains("<class IOThunderboltLocalNode,") {
                section = Section::LocalNode;
            } else if line.contains("<class IOThunderboltXDomainLink,") {
                section = Section::XDomainLink;
            } else if line.contains("<class IOEthernetInterface,") {
                section = Section::EthernetInterface;
            } else if line.contains("<class AppleThunderboltRDMAInterface,") {
                if acc.rdma_dev.is_none() {
                    if let Some(name) = extract_ioreg_node_name(line) {
                        acc.rdma_dev = Some(name.to_string());
                    }
                }
                section = Section::Other;
            } else {
                section = Section::Other;
            }
            continue;
        }
        match section {
            Section::LocalNode => {
                if acc.local_uuid.is_none() {
                    if let Some(u) = extract_ioreg_quoted_value(line, "Domain UUID") {
                        acc.local_uuid = Some(u.to_ascii_uppercase());
                    }
                }
            }
            Section::XDomainLink => {
                if acc.remote_uuid.is_none() {
                    if let Some(u) = extract_ioreg_quoted_value(line, "Domain UUID") {
                        acc.remote_uuid = Some(u.to_ascii_uppercase());
                    }
                }
            }
            Section::EthernetInterface => {
                if acc.bsd_name.is_none() {
                    if let Some(bsd) = extract_ioreg_quoted_value(line, "BSD Name") {
                        acc.bsd_name = Some(bsd.to_string());
                    }
                }
            }
            Section::Other => {}
        }
    }
    if let Some(last) = current.take() {
        flush(last, &mut out);
    }
    out
}

fn merge_rdma_topology(
    mut ports: Vec<RdmaPortTopology>,
    states: &BTreeMap<String, String>,
    ipv4s: &BTreeMap<String, String>,
) -> Vec<RdmaPortTopology> {
    for p in &mut ports {
        p.state = states.get(&p.dev).cloned();
        p.ipv4 = ipv4s.get(&p.dev).cloned();
    }
    ports
}

struct RdmaWatch {
    ports: Option<BTreeMap<String, String>>,
    topology: Option<Vec<RdmaPortTopology>>,
    at: Option<f64>,
    next: f64,
}

impl RdmaWatch {
    fn new() -> Self {
        Self {
            ports: None,
            topology: None,
            at: None,
            next: 0.0,
        }
    }

    fn check(
        &mut self,
        now: f64,
    ) -> (
        Option<BTreeMap<String, String>>,
        Option<Vec<RdmaPortTopology>>,
    ) {
        if now >= self.next {
            let ibv_bin = find_ibv_devinfo_bin();
            let ioreg_bin = find_ioreg_bin();
            if ibv_bin.is_none() && ioreg_bin.is_none() {
                self.next = now + RDMA_MISSING_BACKOFF_S;
                return (None, None);
            }
            self.next = now + RDMA_POLL_S;

            let mut states = BTreeMap::new();
            let mut ipv4s = BTreeMap::new();
            let mut got_any = false;

            if let Some(bin) = ibv_bin {
                let out = Command::new(&bin)
                    .arg("-v")
                    .output()
                    .ok()
                    .filter(|o| o.status.success())
                    .or_else(|| Command::new(&bin).output().ok().filter(|o| o.status.success()));
                if let Some(out) = out {
                    let (p, ips) =
                        parse_ibv_devinfo_verbose(&String::from_utf8_lossy(&out.stdout));
                    if !p.is_empty() {
                        states = p;
                        ipv4s = ips;
                        self.ports = Some(states.clone());
                        got_any = true;
                    }
                }
            }

            if let Some(bin) = ioreg_bin {
                if let Ok(out) = Command::new(bin)
                    .args(["-r", "-l", "-c", "IOThunderboltController"])
                    .output()
                {
                    if out.status.success() {
                        let parsed =
                            parse_ioreg_tb_topology(&String::from_utf8_lossy(&out.stdout));
                        if !parsed.is_empty() {
                            self.topology =
                                Some(merge_rdma_topology(parsed, &states, &ipv4s));
                            got_any = true;
                        }
                    }
                }
            }

            if got_any {
                self.at = Some(now);
            }
        }
        match self.at {
            Some(at) if now - at <= RDMA_STALE_S => (self.ports.clone(), self.topology.clone()),
            _ => (None, None),
        }
    }
}

struct RefusalLog {
    next: HashMap<u16, f64>,
}

impl RefusalLog {
    fn new() -> Self {
        Self {
            next: HashMap::new(),
        }
    }

    fn note(&mut self, now: f64, status: u16, url: &str) {
        if now < self.next.get(&status).copied().unwrap_or(0.0) {
            return;
        }
        self.next.insert(status, now + REFUSAL_LOG_S);
        eprintln!("metrics refused: HTTP {status} from {url}");
    }
}

// ---------------------------------------------------------------------------
// Minimal HTTP/HTTPS client (reuses hyper + tokio-rustls already in Cargo.toml)
// ---------------------------------------------------------------------------

fn build_tls_config() -> Result<Arc<rustls::ClientConfig>, String> {
    let mut roots = rustls::RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    for cert in native.certs {
        let _ = roots.add(cert);
    }
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let cfg = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(cfg))
}

async fn send_http_io<IO>(
    stream: IO,
    req: Request<Full<Bytes>>,
) -> Result<(u16, Bytes), String>
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|e| format!("http handshake: {e}"))?;
    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = sender
        .send_request(req)
        .await
        .map_err(|e| format!("http send: {e}"))?;
    let status = resp.status().as_u16();
    let body = Limited::new(resp.into_body(), MAX_HTTP_BODY_BYTES)
        .collect()
        .await
        .map_err(|e| format!("http body: {e}"))?
        .to_bytes();
    conn_task.abort();
    Ok((status, body))
}

async fn send_http(
    url: &str,
    method: Method,
    body: Option<Bytes>,
    api_key: Option<&str>,
    timeout: Duration,
    tls_cfg: &Option<Arc<rustls::ClientConfig>>,
) -> Result<(u16, Bytes), String> {
    let parsed = parse_http_url(url)?;
    let addr = format!("{}:{}", parsed.host, parsed.port);
    let host_header = if (parsed.scheme == "http" && parsed.port == 80)
        || (parsed.scheme == "https" && parsed.port == 443)
    {
        parsed.host.clone()
    } else {
        addr.clone()
    };

    let uri: http::Uri = url
        .parse()
        .map_err(|_| format!("invalid URL: {url:?}"))?;
    let path = uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "/".to_string());

    let mut builder = Request::builder()
        .method(method)
        .uri(&path)
        .header(header::HOST, &host_header)
        .header(header::CONNECTION, "close");
    if body.is_some() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    if let Some(key) = api_key {
        if !key.is_empty() {
            builder = builder.header("X-Api-Key", key);
        }
    }
    let payload = body.unwrap_or_default();
    let req = builder
        .body(Full::new(payload))
        .map_err(|e| format!("request build: {e}"))?;

    tokio::time::timeout(timeout, async move {
        let tcp = TcpStream::connect(&addr)
            .await
            .map_err(|e| format!("connect {addr}: {e}"))?;
        if parsed.scheme == "https" {
            let cfg = tls_cfg
                .as_ref()
                .ok_or_else(|| "TLS client config unavailable".to_string())?;
            let connector = tokio_rustls::TlsConnector::from(Arc::clone(cfg));
            let server_name = rustls_pki_types::ServerName::try_from(parsed.host.clone())
                .map_err(|_| format!("invalid TLS server name: {}", parsed.host))?;
            let tls_stream = connector
                .connect(server_name, tcp)
                .await
                .map_err(|e| format!("tls connect {addr}: {e}"))?;
            send_http_io(tls_stream, req).await
        } else {
            send_http_io(tcp, req).await
        }
    })
    .await
    .map_err(|_| format!("timeout after {}ms", timeout.as_millis()))?
}

async fn fetch_metrics(
    url: &str,
    now: f64,
    refusals: &mut RefusalLog,
    tls_cfg: &Option<Arc<rustls::ClientConfig>>,
) -> Option<Value> {
    let (status, body) = send_http(
        url,
        Method::GET,
        None,
        None,
        Duration::from_secs(2),
        tls_cfg,
    )
    .await
    .ok()?;
    if status != 200 {
        let is_worker = status == 404
            && serde_json::from_slice::<Value>(&body)
                .ok()
                .and_then(|v| v.get("error").and_then(Value::as_str).map(|s| s == "worker"))
                .unwrap_or(false);
        if !is_worker {
            refusals.note(now, status, url);
        }
        return None;
    }
    serde_json::from_slice::<Value>(&body).ok()
}

async fn post_ingest(
    router_url: &str,
    api_key: Option<&str>,
    body: &Value,
    tls_cfg: &Option<Arc<rustls::ClientConfig>>,
) -> Result<(), String> {
    let ingest_url = format!("{}/ingest", router_url.trim_end_matches('/'));
    let raw = serde_json::to_vec(body).map_err(|e| format!("json encode: {e}"))?;
    let (status, resp) = send_http(
        &ingest_url,
        Method::POST,
        Some(Bytes::from(raw)),
        api_key,
        Duration::from_secs(5),
        tls_cfg,
    )
    .await?;
    if !(200..300).contains(&status) {
        let msg = String::from_utf8_lossy(&resp);
        return Err(format!("HTTP {status} from {ingest_url}: {}", msg.trim()));
    }
    Ok(())
}

/// Run the native `mlx-router agent` loop until `SIGINT` / `SIGTERM` (or one sample if `--once`).
pub async fn run_agent(args: AgentArgs) -> Result<(), String> {
    let api_key = if args.dry_run {
        None
    } else {
        resolve_ingest_key(&args)?
    };
    let tls_cfg = if args.router.starts_with("https://")
        || args
            .metrics
            .as_deref()
            .is_some_and(|u| u.starts_with("https://"))
    {
        Some(build_tls_config()?)
    } else {
        None
    };

    let hw = local_hardware();
    let mut rates = Rates::new();
    let mut tp_watch = TpWatch::new(args.name.clone());
    let mut smc = platform::SmcClient::new();
    let mut temp_watch = TempWatch::new();
    let mut cpu_load = CpuLoad::default();
    let mut latch_watch = LatchWatch::new();
    let mut rdma_watch = RdmaWatch::new();
    let mut refusals = RefusalLog::new();
    let mut failing = false;

    // Prime CPU ticks so `--once` / `--dry-run` gets a real CPU percentage on its single tick.
    if args.once || args.dry_run {
        let _ = cpu_load.sample();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let interval = Duration::from_secs_f64(args.interval_s);
    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();

    loop {
        let loop_start = tokio::time::Instant::now();
        let now = unix_now_s();

        let (used_gb, total_gb_mem) = platform::read_memory();
        let fetched = match args.metrics.as_deref() {
            Some(url) => fetch_metrics(url, now, &mut refusals, &tls_cfg).await,
            None => None,
        };
        let measured = rates.update(fetched.as_ref(), now);
        let role = tp_watch.check(now, measured.serving);
        let gpu_pct = platform::read_gpu_percent();
        let watts = smc.read_watts();
        let temp = temp_watch.check(now, &mut smc);
        let cpu = cpu_load.sample();
        let latch = latch_watch.check(now);
        let (rdma_ports, rdma_topology) = rdma_watch.check(now);

        let total_gb = total_gb_mem.or(hw.mem_total_gb);
        let mut payload = json!({
            "node": args.name,
            "gpu": gpu_pct,
            "mem_gb": used_gb.map(round1),
            "mem_total_gb": total_gb.map(|v| v.round()),
            "t": now as i64,
            "dec": measured.dec,
            "pre": measured.pre,
            "dec_last": measured.dec_last,
            "pre_last": measured.pre_last,
            "dec_last_age": measured.dec_last_age,
            "pre_last_age": measured.pre_last_age,
            "running": measured.running,
            "serving": measured.serving,
            "worker": role.worker,
            "follows": role.follows,
            "temp": temp,
            "watts": watts,
            "cpu": cpu,
        });
        if let Some(obj) = payload.as_object_mut() {
            if let Some(ref chip) = hw.chip {
                obj.insert("chip".into(), json!(chip));
            }
            if let Some(c) = hw.cpu_cores {
                obj.insert("cpu_cores".into(), json!(c));
            }
            if let Some(g) = hw.gpu_cores {
                obj.insert("gpu_cores".into(), json!(g));
            }
            if let Some(l) = latch {
                obj.insert("latch".into(), l);
            }
            if let Some(rp) = rdma_ports {
                obj.insert("rdma_ports".into(), json!(rp));
            }
            if let Some(rt) = rdma_topology {
                obj.insert("rdma_topology".into(), json!(rt));
            }
        }

        if args.dry_run {
            println!(
                "{}",
                serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string())
            );
            return Ok(());
        }

        match post_ingest(&args.router, api_key.as_deref(), &payload, &tls_cfg).await {
            Ok(()) => {
                if failing {
                    println!("router reachable again");
                }
                failing = false;
            }
            Err(err) => {
                if args.once {
                    return Err(err);
                }
                if !failing {
                    eprintln!("report failed: {err}");
                }
                failing = true;
            }
        }

        if args.once {
            return Ok(());
        }

        let wait = interval.saturating_sub(loop_start.elapsed());
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = tokio::signal::ctrl_c() => break,
            _ = async {
                if let Some(ref mut s) = sigterm {
                    let _ = s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => break,
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn parses_agent_args_and_board_alias() {
        let a = AgentArgs::try_parse_from([
            "--board",
            "http://10.0.0.1:11234",
            "--name",
            "m5max",
            "--metrics",
            "none",
            "--interval",
            "2.0",
            "--once",
        ])
        .unwrap();
        assert_eq!(a.router, "http://10.0.0.1:11234");
        assert_eq!(a.name, "m5max");
        assert_eq!(a.metrics, None);
        assert_eq!(a.interval_s, 2.0);
        assert!(a.once);
        assert!(!a.dry_run);

        assert!(AgentArgs::try_parse_from(["--router", "http://10.0.0.1:11234", "--name", "BAD NAME!"]).is_err());
        assert!(AgentArgs::try_parse_from(["--router", "http://10.0.0.1:11234", "--interval", "0.05"]).is_err());
    }

    #[test]
    fn sanitizes_hostnames_to_valid_node_names() {
        assert_eq!(sanitize_node_name("studio1.lan").as_deref(), Some("studio1"));
        assert_eq!(
            sanitize_node_name("My-MacBook-Pro.local.").as_deref(),
            Some("my-macbook-pro")
        );
        assert_eq!(sanitize_node_name("m4max").as_deref(), Some("m4max"));
    }

    #[test]
    fn parses_vm_stat_and_ioreg_and_temp_and_latch() {
        let vm = "\
Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                               1000.
Pages active:                             5000.
Pages inactive:                           2000.
Pages speculative:                         500.
Pages purgeable:                           500.
";
        // total = 1 GiB, spare = 4000 * 16384 = 65536000 bytes (~0.061035 GiB)
        let used = parse_vm_stat(vm, 1_073_741_824).unwrap();
        assert!((used - (1.0 - 65_536_000.0 / 1_073_741_824.0)).abs() < 1e-6);

        let ioreg = r#""PerformanceStatistics" = {"Device Utilization %"=87,"Renderer Utilization %"=42}"#;
        assert_eq!(parse_ioreg_gpu_util(ioreg), Some(87.0));

        assert_eq!(parse_gpu_temp_text("CPU 47.3°C · GPU 45.9°C"), Some(45.9));
        assert_eq!(parse_gpu_temp_text("GPU 250.0°C"), None);

        let latch_json = r#"{
            "processLatch": "sprint-lease",
            "isolatedTaskRunning": true,
            "capacity": {"gpuReserved": false},
            "jobs": [
                {"jobID": "j1", "name": "bench-run", "state": "running", "pid": 4242, "elapsedSeconds": 12.34, "complete": false},
                {"jobID": "j2", "name": "omp-build", "state": "queued", "blockedBy": "waiting for temp", "elapsedSeconds": 5.0, "complete": false},
                {"name": "old", "state": "done", "complete": true}
            ],
            "tasks": [
                {"id": "j1", "task": {"requirements": {"gpu": true, "cpuCores": 16, "memoryMiB": 32768, "mode": "isolated"}}},
                {"id": "j2", "task": {"requirements": {"gpu": false, "cpuCores": 8, "memoryMiB": 12288, "mode": "batch"}}}
            ]
        }"#;
        let parsed = parse_latch_view(latch_json).unwrap();
        assert_eq!(parsed["process_latch"], json!("sprint-lease"));
        assert_eq!(parsed["isolated"], json!(true));
        assert_eq!(parsed["gpu_reserved"], json!(false));
        assert_eq!(parsed["jobs"].as_array().unwrap().len(), 2);
        assert_eq!(parsed["jobs"][0]["name"], json!("bench-run"));
        assert_eq!(parsed["jobs"][0]["elapsed_s"], json!(12.3));
        assert_eq!(parsed["jobs"][0]["gpu"], json!(true));
        assert_eq!(parsed["jobs"][0]["cpu_cores"], json!(16));
        assert_eq!(parsed["jobs"][1]["name"], json!("omp-build"));
        assert_eq!(parsed["jobs"][1]["gpu"], json!(false));
        assert_eq!(parsed["jobs"][1]["mode"], json!("batch"));
        assert_eq!(parsed["jobs"][1]["blocked_by"], json!("waiting for temp"));
    }

    #[test]
    fn detects_tp_worker_role_and_computes_wrapping_cpu_load() {
        let lines = vec![
            "ssh studio2 mlx-serve worker --coordinator 10.254.12.1:5000".to_string(),
            "/opt/mlx-serve worker --coordinator 10.254.13.3:5100".to_string(),
        ];
        assert_eq!(
            tp_role(&lines, "studio4"),
            TpRole {
                worker: true,
                follows: Some("studio3".to_string()),
            }
        );
        // Self-coordinator is ignored.
        assert_eq!(
            tp_role(&lines, "studio3"),
            TpRole {
                worker: false,
                follows: None,
            }
        );

        let mut cpu = CpuLoad::default();
        assert_eq!(cpu.update(Some([u32::MAX as u64 - 10, 100, 1000, 0])), None);
        // user wrapped by +20, system +10, idle +70 -> 30 / 100 = 30.0%
        assert_eq!(cpu.update(Some([9, 110, 1070, 0])), Some(30.0));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn smc_key_data_layout_matches_kernel_abi() {
        use platform::SmcKeyData;
        assert_eq!(std::mem::size_of::<SmcKeyData>(), 80);
        assert_eq!(std::mem::offset_of!(SmcKeyData, key), 0);
        assert_eq!(std::mem::offset_of!(SmcKeyData, vers), 4);
        assert_eq!(std::mem::offset_of!(SmcKeyData, plimit), 12);
        assert_eq!(std::mem::offset_of!(SmcKeyData, info), 28);
        assert_eq!(std::mem::offset_of!(SmcKeyData, result), 40);
        assert_eq!(std::mem::offset_of!(SmcKeyData, status), 41);
        assert_eq!(std::mem::offset_of!(SmcKeyData, data8), 42);
        assert_eq!(std::mem::offset_of!(SmcKeyData, data32), 44);
        assert_eq!(std::mem::offset_of!(SmcKeyData, bytes), 48);
    }

    #[tokio::test]
    async fn posts_ingest_payload_with_api_key_over_loopback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}";
            sock.write_all(resp.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
            req
        });

        let payload = json!({"node": "m5max", "gpu": 12, "mem_total_gb": 128, "chip": "M5 Max"});
        post_ingest(
            &format!("http://{addr}"),
            Some("secret-ingest-key-123456"),
            &payload,
            &None,
        )
        .await
        .unwrap();

        let captured = srv.await.unwrap();
        assert!(captured.starts_with("POST /ingest HTTP/1.1\r\n"));
        assert!(captured
            .to_ascii_lowercase()
            .contains("x-api-key: secret-ingest-key-123456"));
        assert!(captured.contains("\"chip\":\"M5 Max\""));
    }

    #[test]
    fn parses_ibv_devinfo_port_states() {
        let sample = "\
hca_id:\trdma_en2
\ttransport:\t\t\tThunderbolt (100)
\tphys_port_cnt:\t\t\t1
\t\tport:\t1
\t\t\tstate:\t\t\tPORT_ACTIVE (4)
\t\t\tmax_mtu:\t\t4096 (5)

hca_id:\trdma_en3
\ttransport:\t\t\tThunderbolt (100)
\t\tport:\t1
\t\t\tstate:\t\t\tPORT_DOWN (1)

hca_id:\trdma_en4
\t\tport:\t1
\t\t\tstate:\t\t\tPORT_INIT (2)
";
        let ports = parse_ibv_devinfo(sample);
        assert_eq!(ports.get("rdma_en2").map(String::as_str), Some("active"));
        assert_eq!(ports.get("rdma_en3").map(String::as_str), Some("down"));
        assert_eq!(ports.get("rdma_en4").map(String::as_str), Some("init"));
        assert_eq!(ports.len(), 3);
    }

    #[test]
    fn parses_ibv_devinfo_verbose_and_ioreg_tb_topology() {
        let ibv = "\
hca_id:\trdma_en2
\t\tport:\t1
\t\t\tstate:\t\t\tPORT_ACTIVE (4)
\t\t\tGID[  0]:\t\t9d1f:c88d:f2c4:461e:b5dd:a7db:0513:b509
\t\t\tGID[  1]:\t\tfe80::34a4:d0ff:fe63:ed00
\t\t\tGID[  2]:\t\t::ffff:10.254.12.1
hca_id:\trdma_en4
\t\tport:\t1
\t\t\tstate:\t\t\tPORT_DOWN (1)
\t\t\tGID[  0]:\t\t3b22:9e3c:4aca:4071:945c:13b8:63a7:3d17
\t\t\tGID[  2]:\t\t::ffff:0.0.0.0
";
        let (states, ipv4s) = parse_ibv_devinfo_verbose(ibv);
        assert_eq!(states.get("rdma_en2").map(String::as_str), Some("active"));
        assert_eq!(states.get("rdma_en4").map(String::as_str), Some("down"));
        assert_eq!(
            ipv4s.get("rdma_en2").map(String::as_str),
            Some("10.254.12.1")
        );
        assert!(!ipv4s.contains_key("rdma_en4"));

        let ioreg = "\
+-o IOThunderboltControllerType7  <class IOThunderboltControllerType7, id 0x1, registered>
  +-o IOThunderboltLocalNode  <class IOThunderboltLocalNode, id 0x2, registered>
  | |   \"Domain UUID\" = \"9d1fc88d-f2c4-461e-b5dd-a7db0513b509\"
  | |   +-o en2  <class IOEthernetInterface, id 0x3, registered>
  | |   | |   \"BSD Name\" = \"en2\"
  | |   | +-o rdma_en2  <class AppleThunderboltRDMAInterface, id 0x4, registered>
  |   | +-o IOThunderboltXDomainLink  <class IOThunderboltXDomainLink, id 0x5, registered>
  |   |   |   \"Domain UUID\" = \"af97afe6-5325-411b-b67e-233c3079f647\"
+-o IOThunderboltControllerType7  <class IOThunderboltControllerType7, id 0x6, registered>
  +-o IOThunderboltLocalNode  <class IOThunderboltLocalNode, id 0x7, registered>
  | |   \"Domain UUID\" = \"3B229E3C-4ACA-4071-945C-13B863A73D17\"
  | |   +-o en4  <class IOEthernetInterface, id 0x8, registered>
  | |     |   \"BSD Name\" = \"en4\"
";
        let topo = merge_rdma_topology(parse_ioreg_tb_topology(ioreg), &states, &ipv4s);
        assert_eq!(topo.len(), 2);
        assert_eq!(topo[0].dev, "rdma_en2");
        assert_eq!(topo[0].local_uuid, "9D1FC88D-F2C4-461E-B5DD-A7DB0513B509");
        assert_eq!(
            topo[0].remote_uuid.as_deref(),
            Some("AF97AFE6-5325-411B-B67E-233C3079F647")
        );
        assert_eq!(topo[0].state.as_deref(), Some("active"));
        assert_eq!(topo[0].ipv4.as_deref(), Some("10.254.12.1"));

        assert_eq!(topo[1].dev, "rdma_en4");
        assert_eq!(topo[1].remote_uuid, None);
        assert_eq!(topo[1].state.as_deref(), Some("down"));
        assert_eq!(topo[1].ipv4, None);
    }

    #[test]
    fn parse_latch_view_preserves_waiting_for_without_requirements() {
        let sample = r#"{
            "jobs": [
                {"jobID": "t1", "name": "cargo-build", "state": "queued"}
            ],
            "tasks": [
                {"id": "t1", "waitingFor": "waiting for GPU thermal headroom"}
            ]
        }"#;
        let parsed = parse_latch_view(sample).expect("parsed latch view");
        assert_eq!(
            parsed["jobs"][0]["blocked_by"].as_str(),
            Some("waiting for GPU thermal headroom")
        );
    }
}
