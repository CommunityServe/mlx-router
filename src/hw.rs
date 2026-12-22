//! Best-effort local and remote hardware detection (chip, CPU cores, GPU cores, unified memory).
//!
//! Explicit values in `router.json` always take precedence; auto-detection only fills `None`
//! fields so heterogeneous Apple Silicon (M3/M4/M5 Base/Pro/Max/Ultra) and Linux hosts display
//! accurate hardware specs without manual configuration or hardcoded defaults.

use std::ffi::OsStr;
use std::process::Command;
use std::sync::OnceLock;

use serde_json::Value;

/// Detected hardware metadata for a single host/node.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HardwareInfo {
    pub hostname: Option<String>,
    pub chip: Option<String>,
    pub cpu_cores: Option<u32>,
    pub gpu_cores: Option<u32>,
    pub mem_total_gb: Option<f64>,
}

static LOCAL_HW: OnceLock<HardwareInfo> = OnceLock::new();

/// Return cached hardware metadata for the host running `mlx-router`.
pub fn local_hardware() -> &'static HardwareInfo {
    LOCAL_HW.get_or_init(detect_local_hardware)
}

/// Normalize a raw CPU/SoC brand string (e.g. `"Apple M5 Max"` -> `"M5 Max"`).
pub fn normalize_chip_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let stripped = trimmed
        .strip_prefix("Apple ")
        .or_else(|| trimmed.strip_prefix("apple "))
        .unwrap_or(trimmed)
        .trim();
    if stripped.is_empty() {
        None
    } else {
        Some(stripped.chars().take(64).collect())
    }
}

/// Convert total memory in bytes to GiB, snapping within 0.05 GiB of whole integers (e.g. 128, 256).
pub fn bytes_to_gb(bytes: f64) -> Option<f64> {
    valid_mem_gb(bytes / (1024.0 * 1024.0 * 1024.0)).map(normalize_mem_gb)
}

fn valid_mem_gb(gb: f64) -> Option<f64> {
    (gb > 0.0 && gb <= 1_000_000.0).then_some(gb)
}

fn normalize_mem_gb(gb: f64) -> f64 {
    let nearest = gb.round();
    if (gb - nearest).abs() <= 0.05 && nearest >= 1.0 {
        nearest
    } else {
        (gb * 10.0).round() / 10.0
    }
}

/// Parse `ioreg -r -d 1 -c AGXAccelerator` output for `(chip_model, gpu_cores)`.
pub fn parse_ioreg_agx(text: &str) -> (Option<String>, Option<u32>) {
    let mut model: Option<String> = None;
    let mut gpu_cores: Option<u32> = None;
    for line in text.lines() {
        let trimmed = line.trim();
        if gpu_cores.is_none() && trimmed.starts_with("\"gpu-core-count\"") {
            if let Some((_, rhs)) = trimmed.split_once('=') {
                if let Ok(n) = rhs.trim().parse::<u32>() {
                    if n > 0 {
                        gpu_cores = Some(n);
                    }
                }
            }
        } else if model.is_none() && trimmed.starts_with("\"model\"") {
            if let Some((_, rhs)) = trimmed.split_once('=') {
                let unquoted = rhs.trim().trim_matches('"');
                model = normalize_chip_name(unquoted);
            }
        }
    }
    (model, gpu_cores)
}

/// Parse and normalize Linux `/proc/meminfo` total memory in GiB.
pub fn parse_proc_meminfo(text: &str) -> Option<f64> {
    proc_meminfo_gb(text, "MemTotal:").map(normalize_mem_gb)
}

pub(crate) fn proc_meminfo_gb(text: &str, field: &str) -> Option<f64> {
    let kib: f64 = text
        .lines()
        .find_map(|line| line.strip_prefix(field))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    valid_mem_gb(kib / (1024.0 * 1024.0))
}

/// Parse Linux `/proc/cpuinfo` for the first `model name`.
pub fn parse_proc_cpuinfo(text: &str) -> Option<String> {
    for line in text.lines() {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("model name") {
                return normalize_chip_name(v);
            }
        }
    }
    None
}

/// Return the first DNS label of a hostname (e.g. `"studio1.lan."` -> `"studio1"`).
pub fn short_hostname(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('.');
    if trimmed.is_empty() {
        return None;
    }
    let first = trimmed.split('.').next().unwrap_or(trimmed).trim();
    if first.is_empty() {
        None
    } else {
        Some(first.to_string())
    }
}

/// Normalize a hostname by trimming whitespace and stripping any trailing `.local`.
pub fn normalize_hostname(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('.');
    let stripped = trimmed
        .strip_suffix(".local")
        .or_else(|| trimmed.strip_suffix(".LOCAL"))
        .unwrap_or(trimmed)
        .trim();
    if stripped.is_empty() {
        None
    } else {
        Some(stripped.to_string())
    }
}

/// True if `host` refers to the local machine running `mlx-router`.
pub fn is_local_host(host: &str) -> bool {
    let h = host.trim().trim_matches(|c| c == '[' || c == ']');
    if h.eq_ignore_ascii_case("localhost") || h == "127.0.0.1" || h == "::1" {
        return true;
    }
    if let Some(ref local_name) = local_hardware().hostname {
        if let Some(norm) = normalize_hostname(h) {
            if norm.eq_ignore_ascii_case(local_name) {
                return true;
            }
        }
        // Also match short hostnames across local domains (e.g. `studio.lan` vs `studio` or `studio.local`),
        // skipping IP literals.
        if h.parse::<std::net::IpAddr>().is_err() {
            if let (Some(local_short), Some(host_short)) =
                (short_hostname(local_name), short_hostname(h))
            {
                if host_short.eq_ignore_ascii_case(&local_short) {
                    return true;
                }
            }
        }
    }
    false
}

fn json_pos_f64(val: Option<&Value>) -> Option<f64> {
    val.and_then(|v| v.as_f64())
        .filter(|x| x.is_finite() && *x > 0.0)
}

fn json_pos_u32(val: Option<&Value>) -> Option<u32> {
    val.and_then(|v| v.as_u64())
        .and_then(|n| u32::try_from(n).ok())
        .filter(|&n| n > 0)
}

/// Extract hardware metadata from a backend `/props` or `/metrics.json` JSON payload.
pub fn extract_hardware_from_json(val: &Value) -> HardwareInfo {
    let Some(obj) = val.as_object() else {
        return HardwareInfo::default();
    };
    let hw_obj = obj
        .get("hardware")
        .or_else(|| obj.get("system"))
        .or_else(|| obj.get("host"))
        .and_then(Value::as_object);
    let mem_obj = obj.get("memory").and_then(Value::as_object);
    let gauges_obj = obj.get("gauges").and_then(Value::as_object);

    let mem_total_gb = json_pos_f64(hw_obj.and_then(|m| m.get("mem_total_gb")))
        .or_else(|| json_pos_f64(obj.get("mem_total_gb")))
        .or_else(|| {
            json_pos_f64(mem_obj.and_then(|m| m.get("total_bytes"))).and_then(bytes_to_gb)
        })
        .or_else(|| {
            json_pos_f64(hw_obj.and_then(|m| m.get("mem_total_bytes"))).and_then(bytes_to_gb)
        })
        .or_else(|| {
            json_pos_f64(gauges_obj.and_then(|m| m.get("memory_total_bytes"))).and_then(bytes_to_gb)
        })
        .or_else(|| {
            json_pos_f64(gauges_obj.and_then(|m| m.get("memory_total_mb")))
                .and_then(|mb| bytes_to_gb(mb * 1024.0 * 1024.0))
        })
        .or_else(|| {
            json_pos_f64(mem_obj.and_then(|m| m.get("total_mb")))
                .and_then(|mb| bytes_to_gb(mb * 1024.0 * 1024.0))
        });

    let chip = hw_obj
        .and_then(|m| m.get("chip").or_else(|| m.get("model")))
        .or_else(|| obj.get("chip"))
        .and_then(Value::as_str)
        .and_then(normalize_chip_name);

    let cpu_cores = json_pos_u32(hw_obj.and_then(|m| m.get("cpu_cores")))
        .or_else(|| json_pos_u32(obj.get("cpu_cores")));

    let gpu_cores = json_pos_u32(hw_obj.and_then(|m| m.get("gpu_cores")))
        .or_else(|| json_pos_u32(obj.get("gpu_cores")));

    let hostname = hw_obj
        .and_then(|m| m.get("hostname"))
        .or_else(|| obj.get("hostname"))
        .and_then(Value::as_str)
        .and_then(normalize_hostname);

    HardwareInfo {
        hostname,
        chip,
        cpu_cores,
        gpu_cores,
        mem_total_gb,
    }
}

pub(crate) fn run_cmd_stdout(bin: impl AsRef<OsStr>, args: &[&str]) -> Option<String> {
    let out = Command::new(bin).args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8(out.stdout).ok()
}

#[cfg(target_os = "macos")]
fn detect_local_hardware() -> HardwareInfo {
    let hostname = run_cmd_stdout("/usr/sbin/sysctl", &["-n", "kern.hostname"])
        .as_deref()
        .and_then(normalize_hostname);
    let mut chip = run_cmd_stdout("/usr/sbin/sysctl", &["-n", "machdep.cpu.brand_string"])
        .as_deref()
        .and_then(normalize_chip_name);
    let cpu_cores = run_cmd_stdout("/usr/sbin/sysctl", &["-n", "hw.ncpu"])
        .and_then(|s| s.trim().parse::<u32>().ok())
        .filter(|&n| n > 0)
        .or_else(|| {
            std::thread::available_parallelism()
                .ok()
                .and_then(|n| u32::try_from(n.get()).ok())
        });
    let mem_total_gb = run_cmd_stdout("/usr/sbin/sysctl", &["-n", "hw.memsize"])
        .and_then(|s| s.trim().parse::<f64>().ok())
        .and_then(bytes_to_gb);
    let (agx_model, gpu_cores) =
        run_cmd_stdout("/usr/sbin/ioreg", &["-r", "-d", "1", "-c", "AGXAccelerator"])
            .map(|s| parse_ioreg_agx(&s))
            .unwrap_or((None, None));
    if chip.is_none() {
        chip = agx_model;
    }
    HardwareInfo {
        hostname,
        chip,
        cpu_cores,
        gpu_cores,
        mem_total_gb,
    }
}

#[cfg(target_os = "linux")]
fn detect_local_hardware() -> HardwareInfo {
    let hostname = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .as_deref()
        .and_then(normalize_hostname);
    let mem_total_gb = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .as_deref()
        .and_then(parse_proc_meminfo);
    let cpu_cores = std::thread::available_parallelism()
        .ok()
        .and_then(|n| u32::try_from(n.get()).ok())
        .filter(|&n| n > 0);
    let chip = std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .as_deref()
        .and_then(parse_proc_cpuinfo);
    HardwareInfo {
        hostname,
        chip,
        cpu_cores,
        gpu_cores: None,
        mem_total_gb,
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn detect_local_hardware() -> HardwareInfo {
    let cpu_cores = std::thread::available_parallelism()
        .ok()
        .and_then(|n| u32::try_from(n.get()).ok())
        .filter(|&n| n > 0);
    HardwareInfo {
        cpu_cores,
        ..HardwareInfo::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_m5_max_and_m5_ultra_ioreg_and_memsize() {
        let ioreg_max = r#"
+-o sgx  <class AGXAcceleratorG17S, id 0x100000443, registered, matched, active, busy 0 (0 ms), retain 45>
    {
      "model" = "Apple M5 Max"
      "gpu-core-count" = 40
    }
"#;
        assert_eq!(
            parse_ioreg_agx(ioreg_max),
            (Some("M5 Max".to_string()), Some(40))
        );
        assert_eq!(bytes_to_gb(137_438_953_472.0), Some(128.0));
        assert_eq!(bytes_to_gb(274_877_906_944.0), Some(256.0));
        assert_eq!(normalize_chip_name("Apple M5 Ultra"), Some("M5 Ultra".to_string()));
        assert_eq!(normalize_hostname("macbook.local."), Some("macbook".to_string()));
        assert_eq!(short_hostname("studio1.lan."), Some("studio1".to_string()));
        assert_eq!(short_hostname("m4max.home.arpa"), Some("m4max".to_string()));
    }

    #[test]
    fn extracts_memory_and_optional_hardware_from_props_json() {
        let props = json!({
            "memory": { "total_bytes": 137438953472_u64, "active_bytes": 60000000000_u64 },
            "hardware": { "chip": "Apple M5 Max", "cpu_cores": 18, "gpu_cores": 40 }
        });
        let hw = extract_hardware_from_json(&props);
        assert_eq!(hw.mem_total_gb, Some(128.0));
        assert_eq!(hw.chip.as_deref(), Some("M5 Max"));
        assert_eq!(hw.cpu_cores, Some(18));
        assert_eq!(hw.gpu_cores, Some(40));

        // Plain sushi /props (only memory.total_bytes)
        let sushi_props = json!({ "memory": { "total_bytes": 274877906944_u64 } });
        let hw2 = extract_hardware_from_json(&sushi_props);
        assert_eq!(hw2.mem_total_gb, Some(256.0));
        assert_eq!(hw2.chip, None);
    }

    #[test]
    fn parses_linux_proc_files() {
        let meminfo = "MemTotal:       131072000 kB\nMemFree:        1000000 kB\n";
        assert_eq!(parse_proc_meminfo(meminfo), Some(125.0));
        assert_eq!(parse_proc_meminfo("MemTotal: 134175000 kB"), Some(128.0));
        let cpuinfo = "processor\t: 0\nmodel name\t: AMD EPYC 9654 96-Core Processor\n";
        assert_eq!(
            parse_proc_cpuinfo(cpuinfo).as_deref(),
            Some("AMD EPYC 9654 96-Core Processor")
        );
    }

    #[test]
    fn proc_meminfo_rejects_out_of_range_values() {
        for value in ["0", "-1", "NaN", "inf", "1048576000001"] {
            let text = format!("MemTotal: {value} kB\nMemAvailable: {value} kB");
            assert_eq!(parse_proc_meminfo(&text), None, "{value}");
            assert_eq!(proc_meminfo_gb(&text, "MemAvailable:"), None, "{value}");
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn detects_local_macos_hardware_without_hardcoding() {
        let hw = local_hardware();
        assert!(hw.chip.as_deref().is_some_and(|s| !s.is_empty()));
        assert!(hw.cpu_cores.is_some_and(|n| n > 0));
        assert!(hw.mem_total_gb.is_some_and(|gb| gb > 0.0));
    }
}
