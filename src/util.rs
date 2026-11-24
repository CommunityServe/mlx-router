//! Shared utility helpers (owned by V2-U1).

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::Serialize;

/// Upper bound (1 year) for converting floating-point seconds into `Duration` / `Instant` deadlines.
pub const MAX_SAFE_DURATION_SECS: f64 = 365.0 * 86400.0;

/// Safely convert a floating-point seconds value into a `Duration` clamped to `[min_s, max_s]`,
/// never panicking on `NaN`, `±Inf`, negative, or huge values.
pub fn safe_duration_secs(secs: f64, min_s: f64, max_s: f64) -> Duration {
    let lo = if min_s.is_finite() && min_s >= 0.0 {
        min_s.min(MAX_SAFE_DURATION_SECS)
    } else {
        0.0
    };
    let hi = if max_s.is_finite() && max_s >= lo {
        max_s.min(MAX_SAFE_DURATION_SECS)
    } else {
        MAX_SAFE_DURATION_SECS.max(lo)
    };
    let clamped = if secs.is_finite() {
        secs.clamp(lo, hi)
    } else if secs.is_sign_positive() {
        hi
    } else {
        lo
    };
    Duration::from_secs_f64(clamped)
}

/// Safely compute `tokio::time::Instant::now() + dur`, clamping to `MAX_SAFE_DURATION_SECS`.
pub fn safe_tokio_deadline(dur: Duration) -> tokio::time::Instant {
    let capped = dur.min(Duration::from_secs(365 * 86400));
    tokio::time::Instant::now()
        .checked_add(capped)
        .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(3600))
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Return `true` if `addr` is an IPv4 `127.0.0.0/8`, IPv6 `::1`, or IPv4-mapped `::ffff:127.0.0.0/8`
/// address, stripping surrounding `[...]` brackets and any `%zone` suffix.
pub fn is_loopback_addr(addr: &str) -> bool {
    let mut text = addr.trim();
    if text.is_empty() {
        return false;
    }
    if text.starts_with('[') && text.ends_with(']') && text.len() >= 2 {
        text = &text[1..text.len() - 1];
    }
    if let Some((ip_part, _zone)) = text.split_once('%') {
        text = ip_part;
    }
    let Ok(ip) = text.parse::<IpAddr>() else {
        return false;
    };
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                mapped.is_loopback()
            } else {
                v6.is_loopback()
            }
        }
    }
}

/// Expand a leading `~` or `~/` using the `HOME` environment variable.
pub fn expand_tilde(path: &str) -> PathBuf {
    if path == "~" {
        if let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty()) {
            return PathBuf::from(home);
        }
    } else if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty()) {
            let mut pb = PathBuf::from(home);
            let rest_trimmed = rest.trim_start_matches('/');
            if !rest_trimmed.is_empty() {
                pb.push(rest_trimmed);
            }
            return pb;
        }
    }
    PathBuf::from(path)
}

/// Expand `~`, read UTF-8 contents of `path`, and return trimmed text (`None` -> `Ok(None)`).
pub fn read_secret_file(path: Option<&str>) -> Result<Option<String>, io::Error> {
    let Some(p) = path else {
        return Ok(None);
    };
    let expanded = expand_tilde(p);
    let contents = fs::read_to_string(expanded)?;
    Ok(Some(contents.trim().to_string()))
}

/// Atomically write `data` to `path` via a same-directory temp file, optional Unix mode,
/// `sync_all`, and `rename`, cleaning up the temp file on any error.
pub fn atomic_write_bytes(path: &Path, data: &[u8], mode: Option<u32>) -> Result<(), io::Error> {
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => {
            fs::create_dir_all(p)?;
            p
        }
        _ => Path::new("."),
    };
    let file_stem = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("tmp");
    let pid = std::process::id();

    let (mut file, tmp_path) = loop {
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".{file_stem}.tmp.{pid}.{seq}"));
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        if let Some(m) = mode {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(m);
        }
        match opts.open(&candidate) {
            Ok(f) => break (f, candidate),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    };

    let write_res = (|| -> Result<(), io::Error> {
        file.write_all(data)?;
        file.flush()?;
        #[cfg(unix)]
        if let Some(m) = mode {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(m))?;
        }
        file.sync_all()?;
        Ok(())
    })();
    drop(file);

    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }
    if let Err(e) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }
    Ok(())
}

/// Atomically serialize `data` as compact UTF-8 JSON and write it to `path`.
pub fn atomic_write_json<T: Serialize>(
    path: &Path,
    data: &T,
    mode: Option<u32>,
) -> Result<(), io::Error> {
    let bytes = serde_json::to_vec(data)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    atomic_write_bytes(path, &bytes, mode)
}

/// Parse a `host:port` or `[ipv6]:port` listen address string.
pub fn parse_listen(listen: &str) -> Result<(String, u16), String> {
    let raw = listen.trim();
    if raw.is_empty() {
        return Err("listen must be a non-empty 'host:port' string".to_string());
    }
    let (host, port_str) = if raw.starts_with('[') {
        let Some(end_bracket) = raw.find("]:") else {
            return Err(format!(
                "invalid listen address {listen:?}: expected '[host]:port'"
            ));
        };
        let host_part = &raw[1..end_bracket];
        if host_part.contains('[') || host_part.contains(']') {
            return Err(format!(
                "invalid listen address {listen:?}: expected '[host]:port'"
            ));
        }
        (host_part, &raw[end_bracket + 2..])
    } else {
        if raw.matches(':').count() != 1 {
            return Err(format!(
                "invalid listen address {listen:?}: expected 'host:port'"
            ));
        }
        let Some((h, p)) = raw.split_once(':') else {
            return Err(format!(
                "invalid listen address {listen:?}: expected 'host:port'"
            ));
        };
        (h, p)
    };

    if host.is_empty() || host.chars().any(char::is_whitespace) || port_str.is_empty() {
        return Err(format!(
            "invalid listen address {listen:?}: expected 'host:port'"
        ));
    }
    if !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid port in listen address {listen:?}"));
    }
    let port: u16 = port_str
        .parse()
        .map_err(|_| format!("invalid port in listen address {listen:?}"))?;
    Ok((host.to_string(), port))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tempfile::TempDir;

    #[test]
    fn test_is_loopback_addr() {
        for addr in [
            "127.0.0.1",
            "127.0.0.2",
            "127.255.255.254",
            "::1",
            "[::1]",
            "::1%lo0",
            "[::1%lo0]",
            "::ffff:127.0.0.1",
            "::ffff:127.1.2.3",
            "[::ffff:127.0.0.1]",
            "  127.0.0.1  ",
        ] {
            assert!(is_loopback_addr(addr), "expected loopback for {addr:?}");
        }

        for addr in [
            "",
            "   ",
            "0.0.0.0",
            "10.0.0.1",
            "192.168.1.1",
            "::",
            "fe80::1%en0",
            "::ffff:10.0.0.1",
            "localhost",
            "not-an-ip",
            "[::1",
            "[::1]:1234",
            "127.0.0.1:8080",
        ] {
            assert!(!is_loopback_addr(addr), "expected non-loopback for {addr:?}");
        }
    }

    #[test]
    fn test_expand_tilde() {
        let home = std::env::var_os("HOME").map(PathBuf::from);
        if let Some(home_dir) = home {
            assert_eq!(expand_tilde("~"), home_dir);
            assert_eq!(expand_tilde("~/"), home_dir);
            assert_eq!(expand_tilde("~/foo/bar"), home_dir.join("foo/bar"));
            assert_eq!(expand_tilde("~//foo"), home_dir.join("foo"));
        }
        assert_eq!(expand_tilde("/abs/path"), PathBuf::from("/abs/path"));
        assert_eq!(expand_tilde("rel/path"), PathBuf::from("rel/path"));
        assert_eq!(expand_tilde("~otheruser/foo"), PathBuf::from("~otheruser/foo"));
    }

    #[test]
    fn test_read_secret_file() {
        assert_eq!(read_secret_file(None).unwrap(), None);

        let tmp = TempDir::new().unwrap();
        let secret_path = tmp.path().join("secret.txt");
        fs::write(&secret_path, "  my-secret-key \n\t").unwrap();
        assert_eq!(
            read_secret_file(Some(secret_path.to_str().unwrap())).unwrap(),
            Some("my-secret-key".to_string())
        );

        let missing = tmp.path().join("missing.txt");
        assert!(read_secret_file(Some(missing.to_str().unwrap())).is_err());

        let invalid_utf8 = tmp.path().join("bad.bin");
        fs::write(&invalid_utf8, [0xff, 0xfe, 0xfd]).unwrap();
        assert!(read_secret_file(Some(invalid_utf8.to_str().unwrap())).is_err());
    }

    #[test]
    fn test_atomic_write_bytes_and_json() {
        let tmp = TempDir::new().unwrap();
        let target = tmp.path().join("nested").join("dir").join("state.json");

        let mut payload = BTreeMap::new();
        payload.insert("pin", "quad");
        payload.insert("mode", "auto");
        atomic_write_json(&target, &payload, Some(0o600)).unwrap();

        let text = fs::read_to_string(&target).unwrap();
        assert_eq!(text, r#"{"mode":"auto","pin":"quad"}"#);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Overwrite with new bytes & mode; ensure no stray temp files remain
        atomic_write_bytes(&target, b"{\"ok\":true}", Some(0o644)).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"{\"ok\":true}");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o644);
        }

        let entries: Vec<_> = fs::read_dir(target.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(entries, vec!["state.json"]);
    }

    #[test]
    fn test_atomic_write_cleans_temp_on_rename_error() {
        let tmp = TempDir::new().unwrap();
        // Target path is an existing directory, so rename must fail and clean up the temp file
        let target_dir = tmp.path().join("existing_dir");
        fs::create_dir(&target_dir).unwrap();
        assert!(atomic_write_bytes(&target_dir, b"hello", Some(0o600)).is_err());

        let entries: Vec<_> = fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(entries, vec!["existing_dir"]);
    }

    #[test]
    fn test_parse_listen() {
        assert_eq!(
            parse_listen("0.0.0.0:11234").unwrap(),
            ("0.0.0.0".to_string(), 11234)
        );
        assert_eq!(
            parse_listen("127.0.0.1:0").unwrap(),
            ("127.0.0.1".to_string(), 0)
        );
        assert_eq!(
            parse_listen("localhost:8080").unwrap(),
            ("localhost".to_string(), 8080)
        );
        assert_eq!(
            parse_listen("[::1]:11234").unwrap(),
            ("::1".to_string(), 11234)
        );
        assert_eq!(parse_listen("[::]:0").unwrap(), ("::".to_string(), 0));

        for bad in [
            "",
            "   ",
            "127.0.0.1",
            ":11234",
            "127.0.0.1:abc",
            "127.0.0.1:70000",
            "127.0.0.1:-1",
            "127.0.0.1:+80",
            "[::1]",
            "[]:1234",
            "::1:1234",
            "bad host:8080",
        ] {
            assert!(parse_listen(bad).is_err(), "expected error for {bad:?}");
        }
    }
}
