//! UI-initiated node borrow/lease control backed by `ds41-tp2x2.sh borrow` and `layout_dir/borrow.*`.

use std::fs::{self, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use crate::cluster::layout::read_borrow_with_id;

pub const MANUAL_MAX_S: u64 = 86_400;
pub const MIN_DURATION_S: u64 = 60;
pub const MAX_DURATION_S: u64 = 86_400;

const UI_LEASE_PREFIX: &str = "ui-lease:";
const RELEASE_PREFIX: &str = ".ui-lease-";
const RELEASE_SUFFIX: &str = ".release";
const MAX_OWNER_CHARS: usize = 48;
const STARTUP_CHECK_TIMEOUT: Duration = Duration::from_secs(30);
const STARTUP_POLL_INTERVAL: Duration = Duration::from_millis(50);

#[cfg(target_os = "macos")]
const O_NOFOLLOW: i32 = 0x0100;
#[cfg(target_os = "linux")]
const O_NOFOLLOW: i32 = 0x20000;
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
const O_NOFOLLOW: i32 = 0;

const WAIT_SCRIPT: &str =
    "trap 'exit 0' TERM INT; while [ ! -e \"$1\" ] && [ \"$(date +%s)\" -lt \"$2\" ]; do sleep 2; done";

static LEASE_SEQ: AtomicU64 = AtomicU64::new(1);

fn unix_now_s() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn is_safe_token_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-')
}

fn is_safe_name(s: &str) -> bool {
    !s.is_empty() && !s.contains("..") && s.chars().all(is_safe_token_char)
}

/// Resolve the sibling `ds41-tp2x2.sh` borrow script beside `layout_dir` (e.g. `~/bench/ds41-tp2x2.sh`).
pub fn resolve_borrow_script(layout_dir: &Path) -> Option<PathBuf> {
    let candidate = layout_dir.parent()?.join("ds41-tp2x2.sh");
    candidate.is_file().then_some(candidate)
}

/// Sanitize a free-form lease owner label into a shell- and KV-safe token (`[A-Za-z0-9._-]`).
pub fn sanitize_owner(raw: Option<&str>) -> String {
    let Some(raw) = raw else {
        return "dashboard".to_string();
    };
    let mut out = String::new();
    let mut prev_dash = false;
    for ch in raw.trim().chars() {
        let mapped = if is_safe_token_char(ch) {
            Some(ch)
        } else if ch.is_whitespace() || ch == '/' || ch == ':' {
            Some('-')
        } else {
            None
        };
        let Some(c) = mapped else {
            continue;
        };
        if c == '-' {
            if prev_dash || out.is_empty() {
                continue;
            }
            prev_dash = true;
        } else {
            prev_dash = false;
        }
        out.push(c);
        if out.len() >= MAX_OWNER_CHARS {
            break;
        }
    }
    let cleaned = out.trim_matches(|c| matches!(c, '.' | '_' | '-'));
    if cleaned.is_empty() {
        "dashboard".to_string()
    } else {
        cleaned.to_string()
    }
}

/// Extract an owner label from a `ui-lease:<owner>` marker token inside `borrow.*.cmd`.
pub fn extract_ui_owner(cmd: &str) -> Option<String> {
    cmd.split_whitespace().find_map(|tok| {
        let owner = tok.strip_prefix(UI_LEASE_PREFIX)?;
        (!owner.is_empty() && owner.chars().all(is_safe_token_char)).then(|| owner.to_string())
    })
}

/// Extract and strictly validate a `.ui-lease-*.release` sentinel path directly inside `layout_dir`.
pub fn extract_ui_release_path(layout_dir: &Path, cmd: Option<&str>) -> Option<PathBuf> {
    let cmd = cmd?;
    for tok in cmd.split_whitespace() {
        let p = Path::new(tok);
        let Some(name) = p.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with(RELEASE_PREFIX)
            || !name.ends_with(RELEASE_SUFFIX)
            || !is_safe_name(name)
        {
            continue;
        }
        if p.parent() == Some(layout_dir) {
            return Some(layout_dir.join(name));
        }
    }
    None
}

/// Validate requested lease duration in seconds (`None` or `0` means manual up to `MANUAL_MAX_S`).
pub fn validate_duration_s(raw: Option<u64>) -> Result<u64, String> {
    match raw {
        None | Some(0) => Ok(MANUAL_MAX_S),
        Some(d) if (MIN_DURATION_S..=MAX_DURATION_S).contains(&d) => Ok(d),
        Some(d) => Err(format!(
            "duration_s {d} out of range ({MIN_DURATION_S}..={MAX_DURATION_S}, or 0/null for manual)"
        )),
    }
}

fn last_nonempty_line(path: &Path) -> Option<String> {
    let raw = fs::read_to_string(path).ok()?;
    let line = raw
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| !l.is_empty())?;
    let mut out = String::new();
    for (i, ch) in line.chars().enumerate() {
        if i >= 240 {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    Some(out)
}

fn open_new_log_file(path: &Path) -> io::Result<std::fs::File> {
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .custom_flags(O_NOFOLLOW)
        .open(path)
}

fn pid_looks_like_borrow(pid: i64, script: &Path, borrow_id: &str, box_name: &str, group_name: &str) -> bool {
    if pid <= 1 {
        return false;
    }
    let Ok(out) = Command::new("/bin/ps")
        .args(["-p", &pid.to_string(), "-o", "command="])
        .output()
    else {
        return false;
    };
    if !out.status.success() {
        return false;
    }
    let cmd = String::from_utf8_lossy(&out.stdout);
    let script_name = script
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("ds41-tp2x2.sh");
    let matches_target = cmd.split_whitespace().any(|tok| {
        tok == borrow_id || tok == box_name || tok == group_name
    });
    cmd.contains(script_name) && cmd.contains("borrow") && matches_target
}

fn send_sigterm(pid: i64) -> bool {
    Command::new("/bin/kill")
        .args(["-TERM", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Start a detached `ds41-tp2x2.sh borrow <target> --max <max_s>` lease (drains, stops model, holds Latch).
pub fn acquire_lease(
    layout_dir: &Path,
    script: &Path,
    box_name: &str,
    group_name: &str,
    owner: Option<&str>,
    duration_s: Option<u64>,
) -> Result<Value, (u16, String)> {
    let target = if is_safe_name(box_name) {
        box_name
    } else if is_safe_name(group_name) {
        group_name
    } else {
        return Err((400, "invalid node identifier".to_string()));
    };
    if !is_safe_name(group_name) {
        return Err((400, "invalid group identifier".to_string()));
    }
    if !script.is_file() {
        return Err((404, "borrow script not found".to_string()));
    }
    if read_borrow_with_id(layout_dir, group_name).is_some() {
        return Err((409, format!("{group_name} is already leased")));
    }
    let max_s = validate_duration_s(duration_s).map_err(|e| (400, e))?;
    let owner_label = sanitize_owner(owner);
    let now = unix_now_s();
    let deadline = now.saturating_add(max_s);
    let seq = LEASE_SEQ.fetch_add(1, Ordering::Relaxed);
    let token = format!("{now:x}-{:x}-{seq:x}", std::process::id());
    let release_path = layout_dir.join(format!("{RELEASE_PREFIX}{target}-{token}{RELEASE_SUFFIX}"));
    let log_path = layout_dir.join(format!("{RELEASE_PREFIX}{target}-{token}.log"));
    let log_file = open_new_log_file(&log_path)
        .map_err(|e| (500, format!("failed to open lease log: {e}")))?;
    let log_err = log_file
        .try_clone()
        .map_err(|e| (500, format!("failed to duplicate lease log handle: {e}")))?;

    let mut cmd = Command::new("bash");
    cmd.arg(script)
        .arg("borrow")
        .arg(target)
        .arg("--max")
        .arg(max_s.to_string())
        .arg("--")
        .arg("/bin/sh")
        .arg("-c")
        .arg(WAIT_SCRIPT)
        .arg(format!("{UI_LEASE_PREFIX}{owner_label}"))
        .arg(&release_path)
        .arg(deadline.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err))
        .process_group(0);

    let mut child = cmd
        .spawn()
        .map_err(|e| (500, format!("failed to spawn borrow script: {e}")))?;
    let pid = child.id();

    let start = Instant::now();
    let mut pending = false;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if status.success() {
                    return Err((500, "borrow exited immediately".to_string()));
                }
                let detail = last_nonempty_line(&log_path)
                    .unwrap_or_else(|| format!("borrow exited with {status}"));
                return Err((409, detail));
            }
            Ok(None) => {
                if read_borrow_with_id(layout_dir, group_name).is_some_and(|(bid, _)| {
                    let raw_cmd = read_raw_borrow_cmd(layout_dir, &bid);
                    extract_ui_release_path(layout_dir, raw_cmd.as_deref()).as_deref()
                        == Some(release_path.as_path())
                }) {
                    break;
                }
                if start.elapsed() >= STARTUP_CHECK_TIMEOUT {
                    pending = true;
                    break;
                }
                thread::sleep(STARTUP_POLL_INTERVAL);
            }
            Err(e) => return Err((500, format!("failed to check borrow status: {e}"))),
        }
    }

    thread::spawn(move || {
        let _ = child.wait();
    });

    Ok(json!({
        "ok": true,
        "pending": pending,
        "action": "acquire",
        "node": group_name,
        "box": target,
        "owner": owner_label,
        "duration_s": max_s,
        "manual": matches!(duration_s, None | Some(0)),
        "deadline": deadline,
        "pid": pid,
    }))
}

fn read_raw_borrow_cmd(layout_dir: &Path, borrow_id: &str) -> Option<String> {
    let raw = fs::read_to_string(layout_dir.join(format!("borrow.{borrow_id}"))).ok()?;
    raw.lines()
        .find_map(|line| line.strip_prefix("cmd="))
        .map(String::from)
}

/// True if `borrow.<borrow_id>` was created by the dashboard UI (`ui-lease:` marker or sentinel path).
pub fn is_ui_borrow(layout_dir: &Path, borrow_id: &str, fallback_cmd: Option<&str>) -> bool {
    let raw = read_raw_borrow_cmd(layout_dir, borrow_id);
    let cmd = raw.as_deref().or(fallback_cmd);
    cmd.is_some_and(|c| extract_ui_owner(c).is_some())
        || extract_ui_release_path(layout_dir, cmd).is_some()
}

/// Release an active UI lease for `group_name` (refuses external CLI borrows).
pub fn release_lease(
    layout_dir: &Path,
    script: &Path,
    box_name: &str,
    group_name: &str,
) -> Result<Value, (u16, String)> {
    let Some((borrow_id, info)) = read_borrow_with_id(layout_dir, group_name) else {
        return Ok(json!({
            "ok": true,
            "action": "release",
            "node": group_name,
            "already_released": true,
        }));
    };
    let raw_cmd = read_raw_borrow_cmd(layout_dir, &borrow_id);
    let cmd_str = raw_cmd.as_deref().or(info.cmd.as_deref());
    let rel_path = extract_ui_release_path(layout_dir, cmd_str);
    let is_ui = cmd_str.is_some_and(|c| extract_ui_owner(c).is_some()) || rel_path.is_some();
    if !is_ui {
        return Err((
            409,
            format!(
                "{group_name} is held by an external borrow ({borrow_id}); release it from the shell"
            ),
        ));
    }

    let mut method = "none";
    let touched_sentinel = if let Some(rel) = rel_path {
        OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .custom_flags(O_NOFOLLOW)
            .open(&rel)
            .map_err(|e| (500, format!("failed to write release sentinel: {e}")))?;
        method = "sentinel";
        true
    } else {
        false
    };

    let holder_alive = info
        .holder
        .is_some_and(|pid| pid_looks_like_borrow(pid, script, &borrow_id, box_name, group_name));

    if holder_alive {
        if !touched_sentinel || info.phase.as_deref() != Some("stopped") {
            if let Some(holder) = info.holder {
                if send_sigterm(holder) {
                    method = if touched_sentinel {
                        "sentinel+sigterm"
                    } else {
                        "sigterm"
                    };
                }
            }
        }
    } else {
        // Stale borrow file whose holder already exited: run `ds41-tp2x2.sh return <id>` to clean up.
        if !script.is_file() {
            return Err((404, "borrow script not found".to_string()));
        }
        let log_target = if is_safe_name(box_name) {
            box_name
        } else {
            group_name
        };
        let seq = LEASE_SEQ.fetch_add(1, Ordering::Relaxed);
        let log_path = layout_dir.join(format!(
            "{RELEASE_PREFIX}{log_target}-return-{:x}-{seq:x}.log",
            unix_now_s()
        ));
        let log_file = open_new_log_file(&log_path)
            .map_err(|e| (500, format!("failed to open return log: {e}")))?;
        let log_err = log_file
            .try_clone()
            .map_err(|e| (500, format!("failed to duplicate return log handle: {e}")))?;
        let mut child = Command::new("bash")
            .arg(script)
            .arg("return")
            .arg(&borrow_id)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(log_err))
            .process_group(0)
            .spawn()
            .map_err(|e| (500, format!("failed to spawn return script: {e}")))?;
        thread::spawn(move || {
            let _ = child.wait();
        });
        method = if touched_sentinel {
            "sentinel+return"
        } else {
            "return"
        };
    }

    Ok(json!({
        "ok": true,
        "action": "release",
        "node": group_name,
        "borrow_id": borrow_id,
        "method": method,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use tempfile::TempDir;

    fn write_fake_script(dir: &Path, body: &str) -> PathBuf {
        let script = dir.join("ds41-tp2x2.sh");
        fs::write(&script, body).unwrap();
        let mut perms = fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&script, perms).unwrap();
        script
    }

    #[test]
    fn sanitize_owner_strips_shell_and_kv_characters() {
        assert_eq!(sanitize_owner(None), "dashboard");
        assert_eq!(sanitize_owner(Some("   ")), "dashboard");
        assert_eq!(sanitize_owner(Some("sam eval")), "sam-eval");
        assert_eq!(
            sanitize_owner(Some("bob;rm -rf / #=bad\nowner=root")),
            "bobrm-rf-bad-ownerroot"
        );
        assert_eq!(sanitize_owner(Some("!!!")), "dashboard");
        assert_eq!(sanitize_owner(Some(&"a".repeat(80))).len(), MAX_OWNER_CHARS);
    }

    #[test]
    fn validate_duration_bounds_and_manual() {
        assert_eq!(validate_duration_s(None).unwrap(), MANUAL_MAX_S);
        assert_eq!(validate_duration_s(Some(0)).unwrap(), MANUAL_MAX_S);
        assert_eq!(validate_duration_s(Some(900)).unwrap(), 900);
        assert_eq!(validate_duration_s(Some(86_400)).unwrap(), 86_400);
        assert!(validate_duration_s(Some(59)).is_err());
        assert!(validate_duration_s(Some(86_401)).is_err());
    }

    #[test]
    fn extract_ui_release_path_rejects_traversal_and_foreign_dirs() {
        let dir = TempDir::new().unwrap();
        let good = dir.path().join(".ui-lease-studio4-abc123.release");
        let cmd = format!("/bin/sh -c '...' ui-lease:sam {} 9999999999", good.display());
        assert_eq!(
            extract_ui_release_path(dir.path(), Some(&cmd)),
            Some(good.clone())
        );
        assert_eq!(extract_ui_owner(&cmd).as_deref(), Some("sam"));

        let bad_traversal = format!(
            "/bin/sh -c '...' ui-lease:sam {}/.ui-lease-../evil.release 1",
            dir.path().display()
        );
        assert_eq!(
            extract_ui_release_path(dir.path(), Some(&bad_traversal)),
            None
        );

        let bad_dir = "/tmp/.ui-lease-studio4-abc123.release";
        assert_eq!(extract_ui_release_path(dir.path(), Some(bad_dir)), None);
    }

    #[test]
    fn acquire_catches_immediate_refusal_and_release_is_idempotent() {
        let base = TempDir::new().unwrap();
        let layout = base.path().join("layout");
        fs::create_dir(&layout).unwrap();
        let script = write_fake_script(
            base.path(),
            "#!/bin/bash\necho 'BORROW-REFUSED studio4 is the last serving capacity'\nexit 1\n",
        );

        let err = acquire_lease(&layout, &script, "studio4", "S4", Some("sam"), Some(900))
            .expect_err("immediate refusal must return 409");
        assert_eq!(err.0, 409);
        assert!(err.1.contains("BORROW-REFUSED"), "got: {}", err.1);

        let rel = release_lease(&layout, &script, "studio4", "S4").unwrap();
        assert_eq!(rel["already_released"], true);
    }

    #[test]
    fn acquire_catches_delayed_refusal_and_waits_for_claim() {
        let base = TempDir::new().unwrap();
        let layout = base.path().join("layout");
        fs::create_dir(&layout).unwrap();
        let refuse = write_fake_script(
            base.path(),
            "#!/bin/bash\nsleep 0.8\necho 'BORROW-REFUSED studio4 is the last serving capacity'\nexit 1\n",
        );

        let err = acquire_lease(&layout, &refuse, "studio4", "S4", Some("sam"), Some(900))
            .expect_err("delayed refusal beyond 500ms must still return 409");
        assert_eq!(err.0, 409);
        assert!(err.1.contains("BORROW-REFUSED"), "got: {}", err.1);

        let delayed_ok = base.path().join("delayed_ok.sh");
        fs::write(
            &delayed_ok,
            r#"#!/bin/bash
set -euo pipefail
LAYOUT="$(dirname "$0")/layout"
cmd="$1"; target="$2"; shift 2
if [ "$cmd" = "borrow" ]; then
  max="$2"; shift 3
  sleep 0.7
  printf 'holder=%s\ncmd=%s\nstart=100\nmax_s=%s\nphase=stopped\nboxes=%s\ngroups=S4\nhold=borrow-%s\n' \
    "$$" "$*" "$max" "$target" "$target" > "$LAYOUT/borrow.$target"
  trap 'rm -f "$LAYOUT/borrow.$target"' EXIT
  "$@"
fi
"#,
        )
        .unwrap();
        let mut perms = fs::metadata(&delayed_ok).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&delayed_ok, perms).unwrap();

        let res = acquire_lease(&layout, &delayed_ok, "studio4", "S4", Some("sam"), Some(900))
            .expect("delayed claim must succeed");
        assert_eq!(res["ok"], true);
        assert_eq!(res["pending"], false);
        assert!(read_borrow_with_id(&layout, "S4").is_some());

        let rel = release_lease(&layout, &delayed_ok, "studio4", "S4").expect("release must succeed");
        assert_eq!(rel["method"], "sentinel");
    }

    #[test]
    fn acquire_and_release_via_sentinel_round_trip() {
        let base = TempDir::new().unwrap();
        let layout = base.path().join("layout");
        fs::create_dir(&layout).unwrap();
        let script = write_fake_script(
            base.path(),
            r#"#!/bin/bash
set -euo pipefail
LAYOUT="$(dirname "$0")/layout"
cmd="$1"; target="$2"; shift 2
if [ "$cmd" = "borrow" ]; then
  max="$2"; shift 3
  printf 'holder=%s\ncmd=%s\nstart=100\nmax_s=%s\nphase=stopped\nboxes=%s\ngroups=S4\nhold=borrow-%s\n' \
    "$$" "$*" "$max" "$target" "$target" > "$LAYOUT/borrow.$target"
  trap 'rm -f "$LAYOUT/borrow.$target"' EXIT
  "$@"
fi
"#,
        );

        let res = acquire_lease(&layout, &script, "studio4", "S4", Some("bench run"), Some(900))
            .expect("acquire must succeed");
        assert_eq!(res["ok"], true);
        assert_eq!(res["owner"], "bench-run");

        let mut seen = false;
        for _ in 0..40 {
            if let Some((_, info)) = read_borrow_with_id(&layout, "S4") {
                assert_eq!(info.lessee.as_deref(), Some("bench-run"));
                seen = true;
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
        assert!(seen, "expected borrow.studio4 to appear");

        // Duplicate acquire must return 409.
        let dup = acquire_lease(&layout, &script, "studio4", "S4", Some("other"), Some(900))
            .expect_err("duplicate acquire must fail");
        assert_eq!(dup.0, 409);

        let rel = release_lease(&layout, &script, "studio4", "S4").expect("release must succeed");
        assert_eq!(rel["method"], "sentinel");

        let mut cleared = false;
        for _ in 0..80 {
            if read_borrow_with_id(&layout, "S4").is_none() {
                cleared = true;
                break;
            }
            thread::sleep(Duration::from_millis(100));
        }
        assert!(cleared, "expected borrow.studio4 to be removed after sentinel release");
    }

    #[test]
    fn release_refuses_cli_borrow_and_recovers_stale_ui_borrow() {
        let base = TempDir::new().unwrap();
        let layout = base.path().join("layout");
        fs::create_dir(&layout).unwrap();
        let script = write_fake_script(
            base.path(),
            r#"#!/bin/bash
set -euo pipefail
LAYOUT="$(dirname "$0")/layout"
if [ "$1" = "return" ]; then
  rm -f "$LAYOUT/borrow.$2"
fi
"#,
        );

        // External CLI borrow must be refused with 409.
        fs::write(
            layout.join("borrow.studio4"),
            "holder=999999\nphase=stopped\ngroups=S4\nboxes=studio4\ncmd=sprint-lease -- sleep 60\n",
        )
        .unwrap();
        let err = release_lease(&layout, &script, "studio4", "S4")
            .expect_err("CLI borrow must not be released by UI");
        assert_eq!(err.0, 409);
        assert!(layout.join("borrow.studio4").exists());

        // Stale UI borrow (dead holder, phase=stopped) must invoke `return` fallback.
        let rel_path = layout.join(".ui-lease-studio4-stale.release");
        fs::write(
            layout.join("borrow.studio4"),
            format!(
                "holder=999999\nphase=stopped\ngroups=S4\nboxes=studio4\ncmd=/bin/sh -c '...' ui-lease:sam {} 1\n",
                rel_path.display()
            ),
        )
        .unwrap();
        let res = release_lease(&layout, &script, "studio4", "S4")
            .expect("stale UI borrow must fall back to return");
        assert_eq!(res["method"], "sentinel+return");
        let mut cleared = false;
        for _ in 0..40 {
            if !layout.join("borrow.studio4").exists() {
                cleared = true;
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
        assert!(cleared, "expected stale borrow.studio4 to be cleaned up by return");
    }
}
