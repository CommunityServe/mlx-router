//! Native node telemetry agent (`mlx-router agent`).
//!
//! Reports one host's GPU utilization, CPU load, unified memory usage, whole-board power (watts),
//! GPU temperature, hardware identity (`chip`, `cpu_cores`, `gpu_cores`, `mem_total_gb`), local
//! `/metrics.json` token rates, TP worker role, and optional Latch lease status to an `mlx-router`
//! server's `POST /ingest` endpoint every second.

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::Method;
use serde_json::{json, Map, Value};

use crate::hw::{local_hardware, normalize_hostname, run_cmd_stdout, short_hostname};
use crate::sampler::Rates;
use crate::types::{unix_now_s, RdmaPortTopology};
use crate::util::{
    build_tls_config, expand_tilde, http_raw_request, parse_http_url, read_secret_file, round_dp,
    HttpRawErr, HttpRawReq,
};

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
                "--no-metrics" => metrics = None,
                "--once" => once = true,
                "--dry-run" => dry_run = true,
                other => {
                    let (flag, inline) = other
                        .split_once('=')
                        .map_or((other, None), |(flag, v)| (flag, Some(OsString::from(v))));
                    let mut value = || {
                        inline
                            .clone()
                            .or_else(|| it.next())
                            .ok_or_else(|| format!("missing value for {flag}"))
                    };
                    let text = |v: OsString| v.to_string_lossy().into_owned();
                    match flag {
                        "--router" | "--board" => router = Some(text(value()?)),
                        "--name" => name = Some(text(value()?)),
                        "--key-file" => key_file = Some(PathBuf::from(value()?)),
                        "--metrics" => {
                            metrics = Some(text(value()?)).filter(|v| {
                                !v.eq_ignore_ascii_case("none") && !v.trim().is_empty()
                            });
                        }
                        "--interval" => interval_s = parse_interval(&text(value()?))?,
                        _ => return Err(format!("unexpected argument: {other}")),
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

fn parse_interval(raw: &str) -> Result<f64, String> {
    let parsed: f64 = raw
        .parse()
        .map_err(|_| format!("invalid --interval: {raw}"))?;
    if !parsed.is_finite() || parsed < 0.2 {
        return Err("--interval must be a finite number >= 0.2".to_string());
    }
    Ok(parsed)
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
    Some(cleaned.trim_matches('-').to_string()).filter(|name| is_valid_node_name(name))
}

fn default_node_name() -> Result<String, String> {
    local_hardware()
        .hostname
        .as_deref()
        .and_then(sanitize_node_name)
        .ok_or_else(|| {
            "could not derive --name from local hostname; pass --name explicitly".to_string()
        })
}

fn read_key_file(path: &Path, label: &str) -> Result<String, String> {
    let shown = path.display();
    let key = read_secret_file(Some(&path.to_string_lossy()))
        .map_err(|e| format!("failed to read {label}{shown}: {e}"))?
        .unwrap_or_default();
    if key.len() < 16 {
        return Err(format!("key in {shown} is shorter than 16 characters"));
    }
    Ok(key)
}

fn resolve_ingest_key(args: &AgentArgs) -> Result<Option<String>, String> {
    if let Some(ref path) = args.key_file {
        return read_key_file(path, "--key-file ").map(Some);
    }
    if let Ok(env_key) = std::env::var("MLX_ROUTER_INGEST_KEY") {
        let trimmed = env_key.trim();
        if !trimmed.is_empty() {
            if trimmed.len() < 16 {
                return Err("MLX_ROUTER_INGEST_KEY is shorter than 16 characters".to_string());
            }
            return Ok(Some(trimmed.to_string()));
        }
    }
    let default_path = expand_tilde(DEFAULT_KEY_FILE);
    if default_path.exists() {
        return read_key_file(&default_path, "").map(Some);
    }
    Ok(None)
}

// ---------------------------------------------------------------------------
// macOS AppleSMC (IOKit) + Mach CPU ticks + ioreg GPU % + vm_stat memory
// ---------------------------------------------------------------------------

#[cfg(target_os = "macos")]
mod platform {
    use super::*;
    use std::ffi::c_void;
    use std::num::NonZeroU32;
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

    /// GPU temperature keys: which of `GPU_TEMP_KEYS` this machine answers, once probed.
    enum TempKeys {
        Unprobed,
        Probed(Vec<&'static str>),
    }

    pub(super) struct SmcClient {
        conn: Option<NonZeroU32>,
        power_key: Option<&'static str>,
        temp_keys: TempKeys,
    }

    impl SmcClient {
        pub(super) fn new() -> Self {
            Self {
                conn: None,
                power_key: None,
                temp_keys: TempKeys::Unprobed,
            }
        }

        fn ensure_open(&mut self) -> Option<NonZeroU32> {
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
                let conn = NonZeroU32::new(conn).filter(|_| status == 0)?;
                self.conn = Some(conn);
                Some(conn)
            }
        }

        fn close(&mut self) {
            if let Some(c) = self.conn.take() {
                // SAFETY: `c` was returned by `IOServiceOpen` and is only closed once.
                unsafe {
                    IOServiceClose(c.get());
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
                    conn.get(),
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

        /// [`Self::call`], dropping the connection on failure so the next read reopens it.
        fn call_or_close(&mut self, request: &SmcKeyData) -> Option<SmcKeyData> {
            let out = self.call(request);
            if out.is_none() {
                self.close();
            }
            out
        }

        pub(super) fn read_float(&mut self, key: &str) -> Option<f64> {
            let mut req = SmcKeyData {
                key: fourcc(key)?,
                data8: SMC_READ_KEYINFO,
                ..SmcKeyData::default()
            };
            let info = self.call_or_close(&req)?;
            let type_bytes = info.info.data_type.to_be_bytes();
            if &type_bytes != b"flt " || info.info.size != 4 {
                return None;
            }
            req.data8 = SMC_READ_BYTES;
            req.info.size = info.info.size;
            let data = self.call_or_close(&req)?;
            let val = f32::from_le_bytes([
                data.bytes[0],
                data.bytes[1],
                data.bytes[2],
                data.bytes[3],
            ]) as f64;
            val.is_finite().then_some(val)
        }

        pub(super) fn read_watts(&mut self) -> Option<f64> {
            // The key that worked last time goes first.
            let keys = self.power_key.into_iter().chain(POWER_KEYS.iter().copied());
            for k in keys {
                if let Some(v) = self.read_float(k).filter(|v| *v > 0.0 && *v <= WATTS_MAX) {
                    self.power_key = Some(k);
                    return Some(v);
                }
            }
            self.power_key = None;
            None
        }

        fn read_temp_key(&mut self, key: &str) -> Option<f64> {
            self.read_float(key)
                .filter(|v| (10.0..=130.0).contains(v))
        }

        pub(super) fn read_gpu_temp(&mut self) -> Option<f64> {
            let keys = match &self.temp_keys {
                TempKeys::Probed(keys) => keys.clone(),
                TempKeys::Unprobed => {
                    let found: Vec<&'static str> = GPU_TEMP_KEYS
                        .iter()
                        .copied()
                        .filter(|k| self.read_temp_key(k).is_some())
                        .collect();
                    self.temp_keys = TempKeys::Probed(found.clone());
                    found
                }
            };
            let temps: Vec<f64> = keys.iter().filter_map(|k| self.read_temp_key(k)).collect();
            (!temps.is_empty()).then(|| round_dp(temps.iter().sum::<f64>() / temps.len() as f64, 1))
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

    unsafe extern "C" {
        fn getloadavg(loadavg: *mut f64, nelem: std::ffi::c_int) -> std::ffi::c_int;
    }

    pub(super) fn read_raw_load_5m() -> Option<f64> {
        let mut avg = [0.0f64; 3];
        // SAFETY: `avg` holds 3 `f64` slots matching `nelem = 3`.
        let n = unsafe { getloadavg(avg.as_mut_ptr(), 3) };
        (n >= 2).then_some(avg[1])
    }

    pub(super) fn read_gpu_percent() -> Option<f64> {
        let args = ["-r", "-d", "1", "-c", "IOAccelerator"];
        parse_ioreg_gpu_util(&run_cmd_stdout("/usr/sbin/ioreg", &args)?)
    }

    static TOTAL_MEM_BYTES: OnceLock<Option<u64>> = OnceLock::new();

    fn total_mem_bytes() -> Option<u64> {
        *TOTAL_MEM_BYTES.get_or_init(|| {
            let out = run_cmd_stdout("/usr/sbin/sysctl", &["-n", "hw.memsize"])?;
            out.trim().parse::<u64>().ok()
        })
    }

    pub(super) fn read_memory() -> (Option<f64>, Option<f64>) {
        let Some(total_bytes) = total_mem_bytes() else {
            return (None, None);
        };
        let total_gb = total_bytes as f64 / 1_073_741_824.0;
        let used_gb = run_cmd_stdout("/usr/bin/vm_stat", &[])
            .and_then(|text| parse_vm_stat(&text, total_bytes));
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
        let args = [
            "--query-gpu=utilization.gpu,power.draw,temperature.gpu",
            "--format=csv,noheader,nounits",
        ];
        let out = run_cmd_stdout("nvidia-smi", &args)?;
        let parts: Vec<&str> = out.lines().next()?.split(',').map(str::trim).collect();
        if parts.len() < 3 {
            return None;
        }
        let num = |i: usize| parts[i].parse::<f64>().ok().filter(|v| v.is_finite());
        Some(NvidiaSample {
            gpu_pct: num(0),
            watts: num(1).filter(|v| *v > 0.0 && *v <= WATTS_MAX),
            temp: num(2).filter(|v| (10.0..=130.0).contains(v)),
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
        best.map(|v| round_dp(v, 1))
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

    pub(super) fn read_raw_load_5m() -> Option<f64> {
        let text = std::fs::read_to_string("/proc/loadavg").ok()?;
        text.split_whitespace().nth(1)?.parse::<f64>().ok()
    }

    pub(super) fn read_memory() -> (Option<f64>, Option<f64>) {
        let Ok(text) = std::fs::read_to_string("/proc/meminfo") else {
            return (None, None);
        };
        let total_gb = crate::hw::proc_meminfo_gb(&text, "MemTotal:");
        let avail_gb = crate::hw::proc_meminfo_gb(&text, "MemAvailable:");
        let used_gb = total_gb
            .zip(avail_gb)
            .and_then(|(total, avail)| (total >= avail).then_some(total - avail));
        (used_gb, total_gb)
    }
}

// ---------------------------------------------------------------------------
// Parsers & Watches
// ---------------------------------------------------------------------------

/// The leading run of `s` whose characters satisfy `keep`.
fn leading(s: &str, keep: impl Fn(char) -> bool) -> &str {
    &s[..s.find(|c| !keep(c)).unwrap_or(s.len())]
}

fn leading_digits(s: &str) -> &str {
    leading(s, |c| c.is_ascii_digit())
}

pub fn parse_ioreg_gpu_util(text: &str) -> Option<f64> {
    let (_, after) = text.split_once("\"Device Utilization %\"")?;
    let (_, rhs) = after.split_once('=')?;
    let val: f64 = leading_digits(rhs.trim_start()).parse().ok()?;
    (0.0..=100.0).contains(&val).then_some(val)
}

pub fn parse_vm_stat(text: &str, total_bytes: u64) -> Option<f64> {
    let (_, header) = text.split_once("page size of ")?;
    let page_size: u64 = leading_digits(header).parse().ok().filter(|&n| n > 0)?;
    let spare_pages = text
        .lines()
        .filter_map(|line| line.strip_prefix("Pages ")?.split_once(':'))
        .filter(|(label, _)| {
            matches!(
                label.trim(),
                "free" | "inactive" | "speculative" | "purgeable"
            )
        })
        .filter_map(|(_, rhs)| leading_digits(rhs.trim()).parse::<u64>().ok())
        .fold(0u64, u64::saturating_add);
    let used_bytes = total_bytes.saturating_sub(spare_pages.saturating_mul(page_size));
    Some(used_bytes as f64 / 1_073_741_824.0)
}

pub fn parse_gpu_temp_text(text: &str) -> Option<f64> {
    let (_, after) = text.split_once("GPU")?;
    let after = after.trim_start();
    let number = leading(after, |c| c.is_ascii_digit() || c == '.');
    if !after[number.len()..].trim_start().starts_with("°C") {
        return None;
    }
    let val: f64 = number.parse().ok()?;
    (10.0..=130.0).contains(&val).then_some(val)
}

fn trimmed(v: Option<&Value>) -> Option<&str> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn clip(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

/// A Latch task's `requirements` and `waitingFor`, joined to jobs by id.
type LatchTaskMeta<'a> = (Option<&'a Map<String, Value>>, Option<&'a str>);

fn latch_job(job: &Value, tasks: &HashMap<&str, LatchTaskMeta<'_>>) -> Option<Value> {
    let jo = job.as_object()?;
    if jo.get("complete").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    let name = trimmed(jo.get("name"))?;
    let task = jo
        .get("jobID")
        .and_then(Value::as_str)
        .and_then(|id| tasks.get(id).copied());
    let (reqs, waiting) = task.unwrap_or_default();
    let req = |key: &str| reqs.and_then(|r| r.get(key));
    let positive = |v: Option<&Value>| v.and_then(Value::as_u64).filter(|&n| n > 0);
    let text = |v: Option<&str>, max| v.map(|s| json!(clip(s, max)));
    let fields = [
        ("name", text(Some(name), 120)),
        ("state", text(trimmed(jo.get("state")).or(Some("running")), 32)),
        ("classification", text(trimmed(jo.get("classification")), 32)),
        ("pid", positive(jo.get("pid")).map(Value::from)),
        (
            "elapsed_s",
            jo.get("elapsedSeconds")
                .and_then(Value::as_f64)
                .filter(|e| e.is_finite() && *e >= 0.0)
                .map(|e| json!(round_dp(e, 1))),
        ),
        ("gpu", req("gpu").and_then(Value::as_bool).map(Value::from)),
        ("cpu_cores", positive(req("cpuCores")).map(Value::from)),
        ("memory_mib", positive(req("memoryMiB")).map(Value::from)),
        ("mode", text(trimmed(req("mode")), 32)),
        (
            "blocked_by",
            text(trimmed(jo.get("blockedBy")).or(waiting), 120),
        ),
    ];
    Some(Value::Object(present(fields)))
}

/// The `(key, value)` pairs that have a value, in order.
fn present<const N: usize>(fields: [(&str, Option<Value>); N]) -> Map<String, Value> {
    fields
        .into_iter()
        .filter_map(|(key, value)| Some((key.to_string(), value?)))
        .collect()
}

pub fn parse_latch_view(text: &str) -> Option<Value> {
    let doc: Value = serde_json::from_str(text).ok()?;
    let obj = doc.as_object()?;
    let list = |key: &str| obj.get(key).and_then(Value::as_array).into_iter().flatten();
    let tasks: HashMap<&str, LatchTaskMeta<'_>> = list("tasks")
        .take(64)
        .filter_map(|task| {
            let inner = task.get("task");
            let id = task
                .get("id")
                .or_else(|| inner.and_then(|t| t.get("id")))?
                .as_str()
                .filter(|s| !s.is_empty())?;
            let reqs = inner
                .and_then(|t| t.get("requirements"))
                .or_else(|| task.get("requirements"))
                .and_then(Value::as_object);
            let waiting = trimmed(task.get("waitingFor"))
                .or_else(|| inner.and_then(|t| trimmed(t.get("waitingFor"))));
            (reqs.is_some() || waiting.is_some()).then_some((id, (reqs, waiting)))
        })
        .collect();
    let jobs: Vec<Value> = list("jobs")
        .filter_map(|job| latch_job(job, &tasks))
        .take(8)
        .collect();
    Some(json!({
        "process_latch": trimmed(obj.get("processLatch")).map(|s| clip(s, 32)),
        "isolated": obj
            .get("isolatedTaskRunning")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        "gpu_reserved": obj
            .get("capacity")
            .and_then(|c| c.get("gpuReserved"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
        "jobs": jobs,
    }))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum TpRole {
    #[default]
    Standalone,
    Worker {
        follows: Option<String>,
    },
}

impl TpRole {
    fn is_worker(&self) -> bool {
        matches!(self, Self::Worker { .. })
    }

    fn follows(&self) -> Option<&str> {
        match self {
            Self::Worker { follows } => follows.as_deref(),
            Self::Standalone => None,
        }
    }
}

/// `studioN` for a TB5 coordinator address `10.254.x.N:port`.
fn coordinator_box(addr: &str) -> Option<String> {
    let host = addr.split(':').next()?;
    let (_, last) = host.strip_prefix("10.254.")?.split_once('.')?;
    let last: u8 = last.parse().ok()?;
    Some(format!("studio{last}"))
}

pub fn tp_role(commands: &[String], self_name: &str) -> TpRole {
    let worker_role = |line: &String| {
        let tokens: Vec<&str> = line.split_whitespace().collect();
        let [program, "worker", ..] = tokens.as_slice() else {
            return None;
        };
        if !program.contains("mlx-serve") {
            return None;
        }
        let follows = tokens
            .windows(2)
            .filter(|pair| pair[0] == "--coordinator")
            .filter_map(|pair| coordinator_box(pair[1]))
            .next_back();
        (follows.as_deref() != Some(self_name)).then_some(TpRole::Worker { follows })
    };
    commands.iter().find_map(worker_role).unwrap_or_default()
}

fn process_commands() -> Option<Vec<String>> {
    let out = run_cmd_stdout("ps", &["-Ao", "command"])?;
    Some(out.lines().map(ToString::to_string).collect())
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
            role: TpRole::default(),
            next: 0.0,
        }
    }

    fn check(&mut self, now: f64, serving: bool) -> TpRole {
        if serving {
            return TpRole::default();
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
        let [user, system, idle, nice]: [u64; 4] =
            std::array::from_fn(|i| c[i].wrapping_sub(p[i]) & 0xFFFF_FFFF);
        let busy = user + system + nice;
        let total = busy + idle;
        (total != 0).then(|| round_dp(100.0 * busy as f64 / total as f64, 1))
    }

    fn sample(&mut self) -> Option<f64> {
        self.update(platform::read_cpu_ticks())
    }
}

/// `preferred` if it is a file, else the first `name` on `PATH`.
fn find_bin(preferred: PathBuf, name: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH").unwrap_or_default();
    let on_path: Vec<PathBuf> = std::env::split_paths(&path_var)
        .map(|dir| dir.join(name))
        .collect();
    std::iter::once(preferred)
        .chain(on_path)
        .find(|candidate| candidate.is_file())
}

fn find_latch_bin() -> Option<PathBuf> {
    find_bin(expand_tilde("~/.local/bin/latch"), "latch")
}

/// A polled value that stays usable for a bounded time after its last good read.
struct PolledCache<T> {
    last: Option<(T, f64)>,
    next_poll_at: f64,
}

impl<T> Default for PolledCache<T> {
    fn default() -> Self {
        Self {
            last: None,
            next_poll_at: 0.0,
        }
    }
}

/// What one poll of an external tool produced.
enum ToolRead<T> {
    /// The binary is not installed: whatever we cached is no longer true.
    Missing,
    /// The binary ran but gave nothing usable: keep the last good value until it goes stale.
    Failed,
    Got(T),
}

impl<T: Clone> PolledCache<T> {
    fn due(&self, now: f64) -> bool {
        now >= self.next_poll_at
    }

    fn store(&mut self, value: T, now: f64) {
        self.last = Some((value, now));
    }

    fn apply(&mut self, read: ToolRead<T>, now: f64) {
        match read {
            ToolRead::Missing => self.last = None,
            ToolRead::Failed => {}
            ToolRead::Got(value) => self.store(value, now),
        }
    }

    fn fresh(&self, now: f64, stale_s: f64) -> Option<T> {
        match &self.last {
            Some((value, at)) if now - at <= stale_s => Some(value.clone()),
            _ => None,
        }
    }
}

fn check_temp(
    cache: &mut PolledCache<f64>,
    now: f64,
    smc: &mut platform::SmcClient,
) -> Option<f64> {
    if let Some(v) = smc.read_gpu_temp() {
        cache.store(v, now);
        return Some(v);
    }
    if cache.due(now) {
        cache.next_poll_at = now + TEMP_POLL_S;
        let sensed = find_latch_bin()
            .and_then(|bin| run_cmd_stdout(bin, &["sensors"]))
            .and_then(|text| parse_gpu_temp_text(&text));
        if let Some(v) = sensed {
            cache.store(v, now);
        }
    }
    cache.fresh(now, TEMP_STALE_S)
}

fn check_latch(cache: &mut PolledCache<Value>, now: f64) -> Option<Value> {
    if cache.due(now) {
        let Some(bin) = find_latch_bin() else {
            cache.next_poll_at = now + LATCH_MISSING_BACKOFF_S;
            cache.apply(ToolRead::Missing, now);
            return None;
        };
        cache.next_poll_at = now + LATCH_POLL_S;
        let view =
            run_cmd_stdout(bin, &["view", "--json"]).and_then(|text| parse_latch_view(&text));
        cache.apply(view.map_or(ToolRead::Failed, ToolRead::Got), now);
    }
    cache.fresh(now, LATCH_STALE_S)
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
            current_dev = Some(rest.trim().to_string()).filter(|dev| !dev.is_empty());
            continue;
        }
        let Some(dev) = current_dev.as_ref() else {
            continue;
        };
        if let Some(rest) = line.strip_prefix("state:") {
            let state = rest
                .split_whitespace()
                .next()
                .map(|tok| tok.strip_prefix("PORT_").unwrap_or(tok).to_ascii_lowercase())
                .filter(|state| !state.is_empty());
            if let Some(state) = state {
                ports.entry(dev.clone()).or_insert(state);
            }
            continue;
        }
        let gid_ipv4 = line
            .strip_prefix("GID[")
            .and_then(|rest| rest.split_once("]:"))
            .map(|(_, gid)| gid.trim())
            .and_then(|gid| {
                gid.strip_prefix("::ffff:")
                    .or_else(|| gid.strip_prefix("::FFFF:"))
            })
            .and_then(|v4| v4.parse::<Ipv4Addr>().ok())
            .filter(|ip| !ip.is_unspecified());
        if let Some(ip) = gid_ipv4 {
            ipv4s.entry(dev.clone()).or_insert_with(|| ip.to_string());
        }
    }
    (ports, ipv4s)
}

fn extract_ioreg_quoted_value<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let (_, rest) = line.split_once(&format!("\"{key}\" = \""))?;
    let val = rest.split_once('"')?.0.trim();
    (!val.is_empty()).then_some(val)
}

fn extract_ioreg_node_name(line: &str) -> Option<&str> {
    let (_, rest) = line.split_once("+-o ")?;
    let end = rest.find("  <class ").or_else(|| rest.find(" <class "))?;
    let name = rest[..end].trim();
    (!name.is_empty()).then_some(name)
}

/// The child node of a Thunderbolt controller whose properties are being read.
#[derive(Clone, Copy)]
enum TbSection {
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

impl PortAcc {
    fn finish(self) -> Option<RdmaPortTopology> {
        let local_uuid = self.local_uuid?.to_ascii_uppercase();
        let dev = self
            .rdma_dev
            .or_else(|| self.bsd_name.map(|b| format!("rdma_{b}")))?;
        Some(RdmaPortTopology {
            dev,
            local_uuid,
            remote_uuid: self.remote_uuid.map(|u| u.to_ascii_uppercase()),
            state: None,
            ipv4: None,
        })
    }

    /// Enter the `<class …>` child node that `line` opens.
    fn open_child(&mut self, line: &str) -> TbSection {
        if line.contains("<class IOThunderboltLocalNode,") {
            return TbSection::LocalNode;
        }
        if line.contains("<class IOThunderboltXDomainLink,") {
            return TbSection::XDomainLink;
        }
        if line.contains("<class IOEthernetInterface,") {
            return TbSection::EthernetInterface;
        }
        if line.contains("<class AppleThunderboltRDMAInterface,") && self.rdma_dev.is_none() {
            self.rdma_dev = extract_ioreg_node_name(line).map(str::to_string);
        }
        TbSection::Other
    }

    /// Take the first value of the property `section` contributes.
    fn read_property(&mut self, section: TbSection, line: &str) {
        let (slot, key) = match section {
            TbSection::LocalNode => (&mut self.local_uuid, "Domain UUID"),
            TbSection::XDomainLink => (&mut self.remote_uuid, "Domain UUID"),
            TbSection::EthernetInterface => (&mut self.bsd_name, "BSD Name"),
            TbSection::Other => return,
        };
        if slot.is_none() {
            *slot = extract_ioreg_quoted_value(line, key).map(str::to_string);
        }
    }
}

/// Parse `ioreg -r -l -c IOThunderboltController` stdout into per-port Thunderbolt RDMA
/// hardware identities (`dev`, `local_uuid`, `remote_uuid`).
pub fn parse_ioreg_tb_topology(text: &str) -> Vec<RdmaPortTopology> {
    let mut out = Vec::new();
    let mut current: Option<PortAcc> = None;
    let mut section = TbSection::Other;

    for line in text.lines() {
        if line.starts_with("+-o ") {
            let previous = current.replace(PortAcc::default());
            out.extend(previous.and_then(PortAcc::finish));
            section = TbSection::Other;
            continue;
        }
        let Some(acc) = current.as_mut() else {
            continue;
        };
        if line.contains("+-o ") && line.contains("<class ") {
            section = acc.open_child(line);
        } else {
            acc.read_property(section, line);
        }
    }
    out.extend(current.and_then(PortAcc::finish));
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

/// Port states by HCA and the Thunderbolt topology, each from its own last good poll.
type RdmaView = (
    Option<BTreeMap<String, String>>,
    Option<Vec<RdmaPortTopology>>,
);

fn check_rdma(
    ports: &mut PolledCache<BTreeMap<String, String>>,
    topology: &mut PolledCache<Vec<RdmaPortTopology>>,
    now: f64,
) -> RdmaView {
    if ports.due(now) && topology.due(now) {
        let ibv_bin = find_bin(PathBuf::from("/usr/bin/ibv_devinfo"), "ibv_devinfo");
        let ioreg_bin = find_bin(PathBuf::from("/usr/sbin/ioreg"), "ioreg");
        let next = now
            + if ibv_bin.is_none() && ioreg_bin.is_none() {
                RDMA_MISSING_BACKOFF_S
            } else {
                RDMA_POLL_S
            };
        (ports.next_poll_at, topology.next_poll_at) = (next, next);

        let ibv = ibv_bin.map(|bin| {
            run_cmd_stdout(&bin, &["-v"])
                .or_else(|| run_cmd_stdout(&bin, &[]))
                .map(|text| parse_ibv_devinfo_verbose(&text))
                .unwrap_or_default()
        });
        let (states, ipv4s) = ibv.clone().unwrap_or_default();
        ports.apply(
            match ibv {
                None => ToolRead::Missing,
                Some((states, _)) if states.is_empty() => ToolRead::Failed,
                Some((states, _)) => ToolRead::Got(states),
            },
            now,
        );
        let topo = ioreg_bin.map(|bin| {
            run_cmd_stdout(bin, &["-r", "-l", "-c", "IOThunderboltController"])
                .map(|text| parse_ioreg_tb_topology(&text))
                .filter(|found| !found.is_empty())
                .map(|found| merge_rdma_topology(found, &states, &ipv4s))
        });
        topology.apply(
            match topo {
                None => ToolRead::Missing,
                Some(None) => ToolRead::Failed,
                Some(Some(found)) => ToolRead::Got(found),
            },
            now,
        );
    }
    (ports.fresh(now, RDMA_STALE_S), topology.fresh(now, RDMA_STALE_S))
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
// HTTP/HTTPS calls over the shared no-redirect client
// ---------------------------------------------------------------------------

async fn send_http(
    url: &str,
    method: Method,
    body: Option<Bytes>,
    api_key: Option<&str>,
    timeout: Duration,
    tls_cfg: &Option<Arc<rustls::ClientConfig>>,
) -> Result<(u16, Bytes), String> {
    let parsed = parse_http_url(url)?;
    let https = parsed.scheme == "https";
    let addr = format!("{}:{}", parsed.host, parsed.port);
    let host_hdr = if parsed.port == if https { 443 } else { 80 } {
        parsed.host.clone()
    } else {
        addr.clone()
    };

    let uri: http::Uri = url.parse().map_err(|_| format!("invalid URL: {url:?}"))?;
    let path = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("/");

    let mut headers = Vec::new();
    if body.is_some() {
        headers.push(("Content-Type", "application/json"));
    }
    if let Some(key) = api_key.filter(|key| !key.is_empty()) {
        headers.push(("X-Api-Key", key));
    }
    let tls = if https {
        let cfg = tls_cfg
            .as_ref()
            .ok_or_else(|| "TLS client config unavailable".to_string())?;
        Some((cfg, parsed.host.as_str()))
    } else {
        None
    };
    let request = HttpRawReq {
        method,
        path,
        host_hdr: &host_hdr,
        headers: &headers,
        body: body.unwrap_or_default(),
        max_body_bytes: MAX_HTTP_BODY_BYTES,
        timeout,
        connect_timeout: None,
        nodelay: false,
        tls,
    };
    match http_raw_request(&addr, &request).await {
        Ok(response) => Ok((response.status, response.body)),
        Err(HttpRawErr::Timeout | HttpRawErr::ConnectTimeout) => {
            Err(format!("timeout after {}ms", timeout.as_millis()))
        }
        Err(e) => Err(format!("{addr}: {e}")),
    }
}

fn same_origin(a: &str, b: &str) -> bool {
    let (Ok(pa), Ok(pb)) = (parse_http_url(a), parse_http_url(b)) else {
        return false;
    };
    pa.scheme == pb.scheme && pa.host.eq_ignore_ascii_case(&pb.host) && pa.port == pb.port
}

async fn fetch_metrics(
    url: &str,
    api_key: Option<&str>,
    now: f64,
    refusals: &mut RefusalLog,
    tls_cfg: &Option<Arc<rustls::ClientConfig>>,
) -> Option<Value> {
    let (status, body) = send_http(
        url,
        Method::GET,
        None,
        api_key,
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
    let https = |url: &str| url.starts_with("https://");
    let tls_cfg = (https(&args.router) || args.metrics.as_deref().is_some_and(https))
        .then(build_tls_config)
        .transpose()?;

    let hw = local_hardware();
    let mut rates = Rates::new();
    let mut tp_watch = TpWatch::new(args.name.clone());
    let mut smc = platform::SmcClient::new();
    let mut temp_cache = PolledCache::default();
    let mut cpu_load = CpuLoad::default();
    let mut latch_cache = PolledCache::default();
    let mut rdma_ports_cache = PolledCache::default();
    let mut rdma_topology_cache = PolledCache::default();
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
            Some(url) => {
                let metrics_key = api_key.as_deref().filter(|_| same_origin(url, &args.router));
                fetch_metrics(url, metrics_key, now, &mut refusals, &tls_cfg).await
            }
            None => None,
        };
        let measured = rates.update(fetched.as_ref(), now);
        let role = tp_watch.check(now, measured.serving());
        let gpu_pct = platform::read_gpu_percent();
        let watts = smc.read_watts();
        let temp = check_temp(&mut temp_cache, now, &mut smc);
        let cpu = cpu_load.sample();
        let load_5m = platform::read_raw_load_5m()
            .filter(|v| v.is_finite() && *v >= 0.0)
            .map(|v| round_dp(v, 2));
        let latch = check_latch(&mut latch_cache, now);
        let (rdma_ports, rdma_topology) = check_rdma(&mut rdma_ports_cache, &mut rdma_topology_cache, now);

        let total_gb = total_gb_mem.or(hw.mem_total_gb);
        let mut payload = json!({
            "node": args.name,
            "gpu": gpu_pct,
            "mem_gb": used_gb.map(|v| round_dp(v, 1)),
            "mem_total_gb": total_gb.map(|v| v.round()),
            "t": now as i64,
            "dec": measured.dec,
            "pre": measured.pre,
            "dec_last": measured.dec_last,
            "pre_last": measured.pre_last,
            "dec_last_age": measured.dec_last_age,
            "pre_last_age": measured.pre_last_age,
            "running": measured.running,
            "serving": measured.serving(),
            "worker": role.is_worker(),
            "follows": role.follows(),
            "temp": temp,
            "watts": watts,
            "cpu": cpu,
        });
        if let Some(obj) = payload.as_object_mut() {
            obj.extend(present([
                ("chip", hw.chip.as_ref().map(|chip| json!(chip))),
                ("cpu_cores", hw.cpu_cores.map(Value::from)),
                ("gpu_cores", hw.gpu_cores.map(Value::from)),
                ("load_5m", load_5m.map(Value::from)),
                ("latch", latch),
                ("rdma_ports", rdma_ports.map(|ports| json!(ports))),
                ("rdma_topology", rdma_topology.map(|ports| json!(ports))),
            ]));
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
                if std::mem::take(&mut failing) {
                    println!("router reachable again");
                }
            }
            Err(err) if args.once => return Err(err),
            Err(err) => {
                if !std::mem::replace(&mut failing, true) {
                    eprintln!("report failed: {err}");
                }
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
    fn rdma_ports_and_topology_age_independently() {
        let mut ports: PolledCache<BTreeMap<String, String>> = PolledCache::default();
        let mut topology: PolledCache<Vec<RdmaPortTopology>> = PolledCache::default();
        ports.apply(
            ToolRead::Got(BTreeMap::from([("rdma_en2".to_string(), "active".to_string())])),
            100.0,
        );
        // A later topology read must not refresh the port states' timestamp.
        topology.apply(ToolRead::Got(Vec::new()), 200.0);
        let now = 100.0 + RDMA_STALE_S + 1.0;
        assert!(ports.fresh(now, RDMA_STALE_S).is_none());
        assert!(topology.fresh(now, RDMA_STALE_S).is_some());
        // A failed (but present) tool keeps the last good value until it goes stale.
        topology.apply(ToolRead::Failed, 201.0);
        assert!(topology.fresh(201.0, RDMA_STALE_S).is_some());
    }

    #[test]
    fn missing_binary_clears_cached_value_instead_of_flickering() {
        let mut cache: PolledCache<f64> = PolledCache::default();
        cache.apply(ToolRead::Got(61.5), 10.0);
        assert_eq!(cache.fresh(11.0, 60.0), Some(61.5));
        cache.apply(ToolRead::Missing, 12.0);
        assert_eq!(cache.fresh(13.0, 60.0), None);
        // The next poll tick inside the stale window still reports nothing.
        cache.apply(ToolRead::Failed, 14.0);
        assert_eq!(cache.fresh(15.0, 60.0), None);
    }

    #[test]
    fn detects_tp_worker_role_and_computes_wrapping_cpu_load() {
        let lines = vec![
            "ssh studio2 mlx-serve worker --coordinator 10.254.12.1:5000".to_string(),
            "/opt/mlx-serve worker --coordinator 10.254.13.3:5100".to_string(),
        ];
        assert_eq!(
            tp_role(&lines, "studio4"),
            TpRole::Worker {
                follows: Some("studio3".to_string()),
            }
        );
        // Self-coordinator is ignored.
        assert_eq!(
            tp_role(&lines, "studio3"),
            TpRole::Standalone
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
        let (ports, _) = parse_ibv_devinfo_verbose(sample);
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
    fn same_origin_matches_scheme_host_case_and_effective_port() {
        assert!(same_origin(
            "http://10.254.12.1:11234/metrics.json?node=studio2",
            "http://10.254.12.1:11234"
        ));
        assert!(same_origin(
            "HTTP://Studio1.Local:11234/metrics.json",
            "http://studio1.local:11234/"
        ));
        assert!(same_origin(
            "http://studio1.local:80/metrics.json",
            "http://studio1.local"
        ));
        assert!(same_origin(
            "https://studio1.local:443/metrics.json",
            "https://studio1.local"
        ));
        assert!(!same_origin(
            "http://10.254.12.2:11234/metrics.json",
            "http://10.254.12.1:11234"
        ));
        assert!(!same_origin(
            "http://10.254.12.1:11311/metrics.json",
            "http://10.254.12.1:11234"
        ));
        assert!(!same_origin(
            "https://10.254.12.1:11234/metrics.json",
            "http://10.254.12.1:11234"
        ));
        assert!(!same_origin("not-a-url", "http://10.254.12.1:11234"));
    }

    #[tokio::test]
    async fn fetch_metrics_sends_api_key_only_when_provided() {
        async fn serve_once() -> (std::net::SocketAddr, tokio::task::JoinHandle<String>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let handle = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let body = r#"{"gauges":{"requests_running":1}}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
                req
            });
            (addr, handle)
        }

        let mut refusals = RefusalLog::new();
        let (addr, srv) = serve_once().await;
        let val = fetch_metrics(
            &format!("http://{addr}/metrics.json?node=studio2"),
            Some("secret-ingest-key-123456"),
            100.0,
            &mut refusals,
            &None,
        )
        .await
        .expect("metrics json");
        assert_eq!(val["gauges"]["requests_running"], 1);
        let captured = srv.await.unwrap();
        assert!(captured.starts_with("GET /metrics.json?node=studio2 HTTP/1.1\r\n"));
        assert!(captured
            .to_ascii_lowercase()
            .contains("x-api-key: secret-ingest-key-123456"));

        let (addr2, srv2) = serve_once().await;
        let _ = fetch_metrics(
            &format!("http://{addr2}/metrics.json?node=studio2"),
            None,
            101.0,
            &mut refusals,
            &None,
        )
        .await
        .expect("metrics json");
        let captured2 = srv2.await.unwrap();
        assert!(!captured2.to_ascii_lowercase().contains("x-api-key:"));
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

    #[test]
    fn parse_latch_view_joins_nested_task_id_and_requirements() {
        let sample = r#"{
            "processLatch": "shared",
            "isolatedTaskRunning": false,
            "capacity": {"gpuReserved": false},
            "jobs": [
                {
                    "jobID": "67D4E399-1A44-4464-A31F-EFE300FF0E17",
                    "name": "sh",
                    "classification": "ordinary",
                    "state": "running",
                    "pid": 79872,
                    "elapsedSeconds": 12.34,
                    "complete": false
                }
            ],
            "tasks": [
                {
                    "task": {
                        "id": "67D4E399-1A44-4464-A31F-EFE300FF0E17",
                        "name": "sh",
                        "state": "running",
                        "requirements": {
                            "gpu": false,
                            "cpuCores": 1,
                            "memoryMiB": 64,
                            "mode": "batch"
                        }
                    }
                }
            ]
        }"#;
        let parsed = parse_latch_view(sample).expect("parsed latch view");
        assert_eq!(parsed["process_latch"], json!("shared"));
        assert_eq!(parsed["isolated"], json!(false));
        assert_eq!(parsed["gpu_reserved"], json!(false));
        assert_eq!(parsed["jobs"][0]["name"], json!("sh"));
        assert_eq!(parsed["jobs"][0]["classification"], json!("ordinary"));
        assert_eq!(parsed["jobs"][0]["gpu"], json!(false));
        assert_eq!(parsed["jobs"][0]["cpu_cores"], json!(1));
        assert_eq!(parsed["jobs"][0]["memory_mib"], json!(64));
        assert_eq!(parsed["jobs"][0]["mode"], json!("batch"));
    }
}
