//! UI-initiated node borrow/lease control backed by `ds41-tp2x2.sh borrow` and `layout_dir/borrow.*`.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::cluster::layout::read_borrow_with_id;
use crate::util::{atomic_write_json, emit_structured_log, lock_unpoisoned};

pub const MANUAL_MAX_S: u64 = 86_400;
pub const MIN_DURATION_S: u64 = 60;
pub const MAX_DURATION_S: u64 = 86_400;
pub const UI_LEASES_LEDGER_FILE: &str = ".ui-leases.json";
pub(crate) const RECONCILE_RETRY_INTERVAL: Duration = Duration::from_secs(5);
pub(crate) const RECONCILE_RETRY_WINDOW: Duration = Duration::from_secs(120);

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
static LEDGER_LOCK: Mutex<()> = Mutex::new(());

/// Durable record of an active dashboard UI lease stored in `layout_dir/.ui-leases.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedUiLease {
    pub box_name: String,
    pub group_name: String,
    pub owner: String,
    pub deadline: u64,
    pub release_path: String,
    pub manual: bool,
}

/// Summary of the synchronous startup UI lease reconciliation pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconcileSummary {
    pub pruned: usize,
    pub kept_live: usize,
    pub kept_stopped: usize,
    pub skipped_external: usize,
    pub reacquire_scheduled: usize,
}

/// Path to the durable UI lease ledger (`layout_dir/.ui-leases.json`).
pub fn ui_leases_ledger_path(layout_dir: &Path) -> PathBuf {
    layout_dir.join(UI_LEASES_LEDGER_FILE)
}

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

fn validate_ledger_release_path(layout_dir: &Path, raw: &str) -> Option<PathBuf> {
    let p = Path::new(raw);
    let name = p.file_name().and_then(|n| n.to_str())?;
    if !name.starts_with(RELEASE_PREFIX)
        || !name.ends_with(RELEASE_SUFFIX)
        || !is_safe_name(name)
    {
        return None;
    }
    if p.parent() == Some(layout_dir) {
        Some(layout_dir.join(name))
    } else {
        None
    }
}

/// Extract and strictly validate a `.ui-lease-*.release` sentinel path directly inside `layout_dir`.
pub fn extract_ui_release_path(layout_dir: &Path, cmd: Option<&str>) -> Option<PathBuf> {
    let cmd = cmd?;
    for tok in cmd.split_whitespace() {
        if let Some(path) = validate_ledger_release_path(layout_dir, tok) {
            return Some(path);
        }
    }
    None
}

fn read_ui_leases_locked(layout_dir: &Path) -> BTreeMap<String, PersistedUiLease> {
    let path = ui_leases_ledger_path(layout_dir);
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(O_NOFOLLOW)
        .open(&path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return BTreeMap::new(),
        Err(e) => {
            emit_structured_log(&json!({
                "event": "ui_lease_ledger_read_failed",
                "path": path.to_string_lossy(),
                "error": e.to_string(),
            }));
            return BTreeMap::new();
        }
    };
    let mut raw = String::new();
    if let Err(e) = io::BufReader::new(file).read_to_string(&mut raw) {
        emit_structured_log(&json!({
            "event": "ui_lease_ledger_read_failed",
            "path": path.to_string_lossy(),
            "error": e.to_string(),
        }));
        return BTreeMap::new();
    }
    match serde_json::from_str::<BTreeMap<String, PersistedUiLease>>(&raw) {
        Ok(map) => map,
        Err(e) => {
            emit_structured_log(&json!({
                "event": "ui_lease_ledger_parse_failed",
                "path": path.to_string_lossy(),
                "error": e.to_string(),
            }));
            BTreeMap::new()
        }
    }
}

fn write_ui_leases_locked(
    layout_dir: &Path,
    ledger: &BTreeMap<String, PersistedUiLease>,
) -> io::Result<()> {
    if !layout_dir.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "layout_dir does not exist",
        ));
    }
    let path = ui_leases_ledger_path(layout_dir);
    atomic_write_json(&path, ledger, Some(0o600))
}

/// Load the current persisted UI lease ledger from `layout_dir/.ui-leases.json`.
pub fn load_ui_leases(layout_dir: &Path) -> BTreeMap<String, PersistedUiLease> {
    let _guard = lock_unpoisoned(&LEDGER_LOCK);
    read_ui_leases_locked(layout_dir)
}

fn remove_ui_lease(layout_dir: &Path, group_name: &str) -> Option<PersistedUiLease> {
    let _guard = lock_unpoisoned(&LEDGER_LOCK);
    let path = ui_leases_ledger_path(layout_dir);
    if fs::symlink_metadata(&path).is_err() {
        return None;
    }
    let mut ledger = read_ui_leases_locked(layout_dir);
    let removed = ledger.remove(group_name);
    if removed.is_some() {
        if let Err(e) = write_ui_leases_locked(layout_dir, &ledger) {
            emit_structured_log(&json!({
                "event": "ui_lease_ledger_write_failed",
                "action": "remove",
                "node": group_name,
                "error": e.to_string(),
            }));
        }
    }
    removed
}

fn entry_is_expired_or_released(layout_dir: &Path, entry: &PersistedUiLease, now: u64) -> bool {
    if entry.deadline <= now
        || !is_safe_name(&entry.group_name)
        || !is_safe_name(&entry.box_name)
    {
        return true;
    }
    match validate_ledger_release_path(layout_dir, &entry.release_path) {
        Some(rel) => rel.exists(),
        None => true,
    }
}

fn touch_release_sentinel(path: &Path) -> io::Result<()> {
    OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .custom_flags(O_NOFOLLOW)
        .open(path)
        .map(|_| ())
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
    let max_s = validate_duration_s(duration_s).map_err(|e| (400, e))?;
    let manual = matches!(duration_s, None | Some(0));
    let deadline = unix_now_s().saturating_add(max_s);
    acquire_lease_impl(
        layout_dir,
        script,
        box_name,
        group_name,
        owner,
        max_s,
        deadline,
        manual,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn acquire_lease_impl(
    layout_dir: &Path,
    script: &Path,
    box_name: &str,
    group_name: &str,
    owner: Option<&str>,
    max_s: u64,
    deadline: u64,
    manual: bool,
    reconcile_expected_release_path: Option<&str>,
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
    let owner_label = sanitize_owner(owner);
    let now = unix_now_s();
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

    let persisted = PersistedUiLease {
        box_name: target.to_string(),
        group_name: group_name.to_string(),
        owner: owner_label.clone(),
        deadline,
        release_path: release_path.to_string_lossy().to_string(),
        manual,
    };

    let aborted_by_release = {
        let _guard = lock_unpoisoned(&LEDGER_LOCK);
        let mut ledger = read_ui_leases_locked(layout_dir);
        let still_expected = match reconcile_expected_release_path {
            None => true,
            Some(expected) => {
                let expected_released = validate_ledger_release_path(layout_dir, expected)
                    .is_some_and(|p| p.exists());
                !expected_released
                    && unix_now_s() < deadline
                    && ledger
                        .get(group_name)
                        .is_some_and(|cur| cur.release_path == expected)
            }
        };
        if still_expected {
            ledger.insert(group_name.to_string(), persisted);
            if let Err(e) = write_ui_leases_locked(layout_dir, &ledger) {
                emit_structured_log(&json!({
                    "event": "ui_lease_ledger_write_failed",
                    "action": "acquire",
                    "node": group_name,
                    "error": e.to_string(),
                }));
            }
            false
        } else {
            true
        }
    };

    if aborted_by_release {
        let _ = touch_release_sentinel(&release_path);
        let _ = send_sigterm(pid as i64);
        thread::spawn(move || {
            let _ = child.wait();
        });
        return Err((410, "lease released during startup reconciliation".to_string()));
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
        "manual": manual,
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
        let _ = remove_ui_lease(layout_dir, group_name);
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

    let _ = remove_ui_lease(layout_dir, group_name);

    let mut method = "none";
    let touched_sentinel = if let Some(rel) = rel_path {
        touch_release_sentinel(&rel)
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BorrowCheck {
    Missing,
    Live,
    DeadStoppedUi,
    DeadNonStoppedUi,
    External,
}

fn inspect_existing_borrow(
    layout_dir: &Path,
    script: &Path,
    entry: &PersistedUiLease,
) -> BorrowCheck {
    let Some((bid, info)) = read_borrow_with_id(layout_dir, &entry.group_name) else {
        return BorrowCheck::Missing;
    };
    let holder_alive = info.holder.is_some_and(|pid| {
        pid_looks_like_borrow(pid, script, &bid, &entry.box_name, &entry.group_name)
    });
    if holder_alive {
        return BorrowCheck::Live;
    }
    if !is_ui_borrow(layout_dir, &bid, info.cmd.as_deref()) {
        return BorrowCheck::External;
    }
    if info.phase.as_deref() == Some("stopped") {
        BorrowCheck::DeadStoppedUi
    } else {
        BorrowCheck::DeadNonStoppedUi
    }
}

fn reacquire_ui_lease(
    layout_dir: &Path,
    script: &Path,
    entry: &PersistedUiLease,
) -> Result<Value, (u16, String)> {
    let now = unix_now_s();
    if entry.deadline <= now {
        return Err((410, "lease expired".to_string()));
    }
    let remaining_s = entry.deadline.saturating_sub(now);
    let max_s = remaining_s.clamp(MIN_DURATION_S, MAX_DURATION_S);
    acquire_lease_impl(
        layout_dir,
        script,
        &entry.box_name,
        &entry.group_name,
        Some(&entry.owner),
        max_s,
        entry.deadline,
        entry.manual,
        Some(&entry.release_path),
    )
}

/// Reconcile persisted UI leases from `layout_dir/.ui-leases.json` on router startup.
///
/// Prunes expired or sentinel-released entries synchronously, leaves live or dead-holder
/// `phase=stopped` UI borrows intact without restarting `sushi`, and spawns bounded
/// background retry tasks to re-acquire any unexpired UI lease whose `borrow.*` claim was
/// wiped across a reboot.
pub fn reconcile_ui_leases_on_startup(
    layout_dir: &Path,
    shutdown: watch::Receiver<bool>,
) -> (ReconcileSummary, Vec<JoinHandle<()>>) {
    reconcile_ui_leases_with_timing(
        layout_dir,
        shutdown,
        RECONCILE_RETRY_INTERVAL,
        RECONCILE_RETRY_WINDOW,
        None,
    )
}

pub(crate) fn reconcile_ui_leases_with_timing(
    layout_dir: &Path,
    shutdown: watch::Receiver<bool>,
    retry_interval: Duration,
    retry_window: Duration,
    on_reacquired: Option<Arc<dyn Fn() + Send + Sync>>,
) -> (ReconcileSummary, Vec<JoinHandle<()>>) {
    let mut summary = ReconcileSummary::default();
    if !layout_dir.is_dir() {
        return (summary, Vec::new());
    }
    let Some(script) = resolve_borrow_script(layout_dir) else {
        return (summary, Vec::new());
    };
    let ledger_path = ui_leases_ledger_path(layout_dir);
    if fs::symlink_metadata(&ledger_path).is_err() {
        return (summary, Vec::new());
    }

    let entries: Vec<PersistedUiLease> = {
        let _guard = lock_unpoisoned(&LEDGER_LOCK);
        let mut ledger = read_ui_leases_locked(layout_dir);
        if ledger.is_empty() {
            return (summary, Vec::new());
        }
        let now = unix_now_s();
        let before = ledger.len();
        ledger.retain(|group, entry| {
            group == &entry.group_name && !entry_is_expired_or_released(layout_dir, entry, now)
        });
        summary.pruned = before.saturating_sub(ledger.len());
        if summary.pruned > 0 {
            if let Err(e) = write_ui_leases_locked(layout_dir, &ledger) {
                emit_structured_log(&json!({
                    "event": "ui_lease_ledger_write_failed",
                    "action": "prune",
                    "error": e.to_string(),
                }));
            }
        }
        ledger.into_values().collect()
    };

    let mut handles = Vec::new();
    for entry in entries {
        match inspect_existing_borrow(layout_dir, &script, &entry) {
            BorrowCheck::Live => {
                summary.kept_live += 1;
                emit_structured_log(&json!({
                    "event": "ui_lease_reconcile_live",
                    "node": entry.group_name,
                    "box": entry.box_name,
                    "owner": entry.owner,
                    "deadline": entry.deadline,
                }));
            }
            BorrowCheck::DeadStoppedUi => {
                summary.kept_stopped += 1;
                emit_structured_log(&json!({
                    "event": "ui_lease_reconcile_preserved_stopped",
                    "node": entry.group_name,
                    "box": entry.box_name,
                    "owner": entry.owner,
                    "deadline": entry.deadline,
                }));
            }
            BorrowCheck::External => {
                summary.skipped_external += 1;
                emit_structured_log(&json!({
                    "event": "ui_lease_reconcile_skipped_external",
                    "node": entry.group_name,
                    "box": entry.box_name,
                }));
            }
            BorrowCheck::Missing | BorrowCheck::DeadNonStoppedUi => {
                summary.reacquire_scheduled += 1;
                let ld = layout_dir.to_path_buf();
                let sc = script.clone();
                let mut rx = shutdown.clone();
                let cb = on_reacquired.clone();
                handles.push(tokio::spawn(async move {
                    let deadline_at = Instant::now() + retry_window;
                    loop {
                        if *rx.borrow() {
                            break;
                        }
                        let still_active = {
                            let _guard = lock_unpoisoned(&LEDGER_LOCK);
                            let mut ledger = read_ui_leases_locked(&ld);
                            match ledger.get(&entry.group_name) {
                                Some(cur) if cur.release_path == entry.release_path => {
                                    if entry_is_expired_or_released(&ld, cur, unix_now_s()) {
                                        ledger.remove(&entry.group_name);
                                        let _ = write_ui_leases_locked(&ld, &ledger);
                                        false
                                    } else {
                                        true
                                    }
                                }
                                _ => false,
                            }
                        };
                        if !still_active {
                            emit_structured_log(&json!({
                                "event": "ui_lease_reconcile_aborted",
                                "node": entry.group_name,
                                "box": entry.box_name,
                            }));
                            break;
                        }

                        match inspect_existing_borrow(&ld, &sc, &entry) {
                            BorrowCheck::Live => {
                                emit_structured_log(&json!({
                                    "event": "ui_lease_reconcile_live",
                                    "node": entry.group_name,
                                    "box": entry.box_name,
                                }));
                                break;
                            }
                            BorrowCheck::DeadStoppedUi => {
                                emit_structured_log(&json!({
                                    "event": "ui_lease_reconcile_preserved_stopped",
                                    "node": entry.group_name,
                                    "box": entry.box_name,
                                }));
                                break;
                            }
                            BorrowCheck::External => {
                                emit_structured_log(&json!({
                                    "event": "ui_lease_reconcile_skipped_external",
                                    "node": entry.group_name,
                                    "box": entry.box_name,
                                }));
                                break;
                            }
                            BorrowCheck::DeadNonStoppedUi => {
                                // A crashed non-stopped claim is being cleaned up by ds41-tp2x2.sh return;
                                // wait for it to clear before re-acquiring.
                            }
                            BorrowCheck::Missing => {
                                let ld_bg = ld.clone();
                                let sc_bg = sc.clone();
                                let ent_bg = entry.clone();
                                let attempt = tokio::task::spawn_blocking(move || {
                                    reacquire_ui_lease(&ld_bg, &sc_bg, &ent_bg)
                                })
                                .await;
                                match attempt {
                                    Ok(Ok(val)) => {
                                        emit_structured_log(&json!({
                                            "event": "ui_lease_reconcile_reacquired",
                                            "node": entry.group_name,
                                            "box": entry.box_name,
                                            "owner": entry.owner,
                                            "deadline": entry.deadline,
                                            "duration_s": val.get("duration_s"),
                                        }));
                                        if let Some(ref f) = cb {
                                            f();
                                        }
                                        break;
                                    }
                                    Ok(Err((410, reason))) => {
                                        emit_structured_log(&json!({
                                            "event": "ui_lease_reconcile_aborted",
                                            "node": entry.group_name,
                                            "box": entry.box_name,
                                            "reason": reason,
                                        }));
                                        break;
                                    }
                                    Ok(Err((status, error))) => {
                                        emit_structured_log(&json!({
                                            "event": "ui_lease_reconcile_retry",
                                            "node": entry.group_name,
                                            "box": entry.box_name,
                                            "status": status,
                                            "error": error,
                                        }));
                                    }
                                    Err(join_err) => {
                                        emit_structured_log(&json!({
                                            "event": "ui_lease_reconcile_retry",
                                            "node": entry.group_name,
                                            "box": entry.box_name,
                                            "error": join_err.to_string(),
                                        }));
                                    }
                                }
                            }
                        }

                        let now_inst = Instant::now();
                        if now_inst >= deadline_at {
                            emit_structured_log(&json!({
                                "event": "ui_lease_reconcile_exhausted",
                                "node": entry.group_name,
                                "box": entry.box_name,
                                "deadline": entry.deadline,
                            }));
                            break;
                        }
                        let sleep_for = retry_interval.min(deadline_at - now_inst);
                        tokio::select! {
                            biased;
                            _ = rx.wait_for(|stop| *stop) => break,
                            _ = tokio::time::sleep(sleep_for) => {}
                        }
                    }
                }));
            }
        }
    }

    (summary, handles)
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

        let delayed_ok = write_fake_script(
            base.path(),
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
        );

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

    fn standard_borrow_script() -> &'static str {
        r#"#!/bin/bash
set -euo pipefail
LAYOUT="$(dirname "$0")/layout"
cmd="$1"; target="$2"; shift 2
if [ "$cmd" = "borrow" ]; then
  max="$2"; shift 3
  printf 'holder=%s\ncmd=%s\nstart=%s\nmax_s=%s\nphase=stopped\nboxes=%s\ngroups=S4\nhold=borrow-%s\n' \
    "$$" "$*" "$(date +%s)" "$max" "$target" "$target" > "$LAYOUT/borrow.$target"
  trap 'rm -f "$LAYOUT/borrow.$target"' EXIT
  "$@"
elif [ "$cmd" = "return" ]; then
  rm -f "$LAYOUT/borrow.$target"
fi
"#
    }

    #[test]
    fn ledger_persists_on_acquire_with_0600_and_removes_on_release() {
        let base = TempDir::new().unwrap();
        let layout = base.path().join("layout");
        fs::create_dir(&layout).unwrap();

        // Failed acquire must not create or populate the ledger.
        let refuse = write_fake_script(
            base.path(),
            "#!/bin/bash\necho 'BORROW-REFUSED busy'\nexit 1\n",
        );
        assert!(acquire_lease(&layout, &refuse, "studio4", "S4", Some("sam"), Some(900)).is_err());
        assert!(!ui_leases_ledger_path(&layout).exists());

        // Release when ledger file is absent must succeed cleanly.
        let rel_missing = release_lease(&layout, &refuse, "studio4", "S4").unwrap();
        assert_eq!(rel_missing["already_released"], true);
        assert!(!ui_leases_ledger_path(&layout).exists());

        // Successful acquire must persist to .ui-leases.json with mode 0600.
        let script = write_fake_script(base.path(), standard_borrow_script());
        let res = acquire_lease(&layout, &script, "studio4", "S4", Some("sam eval"), Some(900))
            .expect("acquire must succeed");
        let ledger_path = ui_leases_ledger_path(&layout);
        assert!(ledger_path.exists());
        let mode = fs::metadata(&ledger_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let ledger = load_ui_leases(&layout);
        let entry = ledger.get("S4").expect("S4 must be persisted");
        assert_eq!(entry.box_name, "studio4");
        assert_eq!(entry.group_name, "S4");
        assert_eq!(entry.owner, "sam-eval");
        assert_eq!(entry.deadline, res["deadline"].as_u64().unwrap());
        assert!(!entry.manual);
        assert!(validate_ledger_release_path(&layout, &entry.release_path).is_some());

        // Release must remove S4 from the ledger immediately.
        let rel = release_lease(&layout, &script, "studio4", "S4").expect("release must succeed");
        assert_eq!(rel["method"], "sentinel");
        assert!(load_ui_leases(&layout).is_empty());

        for _ in 0..80 {
            if read_borrow_with_id(&layout, "S4").is_none() {
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    #[tokio::test]
    async fn reconcile_recovers_wiped_borrow_after_reboot_for_remaining_time() {
        let base = TempDir::new().unwrap();
        let layout = base.path().join("layout");
        fs::create_dir(&layout).unwrap();
        let script = write_fake_script(base.path(), standard_borrow_script());

        let deadline = unix_now_s() + 420;
        let orig_rel = layout.join(".ui-lease-studio4-preboot.release");
        let mut initial = BTreeMap::new();
        initial.insert(
            "S4".to_string(),
            PersistedUiLease {
                box_name: "studio4".to_string(),
                group_name: "S4".to_string(),
                owner: "sam".to_string(),
                deadline,
                release_path: orig_rel.to_string_lossy().to_string(),
                manual: false,
            },
        );
        atomic_write_json(&ui_leases_ledger_path(&layout), &initial, Some(0o600)).unwrap();
        assert!(read_borrow_with_id(&layout, "S4").is_none());

        let (_tx, rx) = watch::channel(false);
        let (summary, handles) = reconcile_ui_leases_with_timing(
            &layout,
            rx,
            Duration::from_millis(50),
            Duration::from_secs(3),
            None,
        );
        assert_eq!(summary.pruned, 0);
        assert_eq!(summary.reacquire_scheduled, 1);
        for h in handles {
            h.await.unwrap();
        }

        let (bid, info) = read_borrow_with_id(&layout, "S4").expect("borrow must be re-acquired");
        assert_eq!(bid, "studio4");
        assert_eq!(info.lessee.as_deref(), Some("sam"));
        let max_s = info.max_s.expect("max_s recorded") as u64;
        assert!(
            (360..=420).contains(&max_s),
            "expected remaining_s ~420, got {max_s}"
        );

        let updated = load_ui_leases(&layout);
        let entry = updated.get("S4").expect("ledger must keep S4");
        assert_eq!(entry.deadline, deadline, "original deadline must be preserved");
        assert_ne!(
            entry.release_path,
            orig_rel.to_string_lossy(),
            "release_path must update to new live borrow sentinel"
        );

        let _ = release_lease(&layout, &script, "studio4", "S4");
        for _ in 0..80 {
            if read_borrow_with_id(&layout, "S4").is_none() {
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    #[tokio::test]
    async fn reconcile_retries_transient_409_and_succeeds() {
        let base = TempDir::new().unwrap();
        let layout = base.path().join("layout");
        fs::create_dir(&layout).unwrap();
        let counter_file = layout.join("attempts.txt");
        let script = write_fake_script(
            base.path(),
            &format!(
                r#"#!/bin/bash
set -euo pipefail
LAYOUT="$(dirname "$0")/layout"
COUNT_FILE="{}"
cmd="$1"; target="$2"; shift 2
if [ "$cmd" = "borrow" ]; then
  n=$(($(cat "$COUNT_FILE" 2>/dev/null || echo 0) + 1))
  echo "$n" > "$COUNT_FILE"
  if [ "$n" -lt 3 ]; then
    echo "BORROW-REFUSED return still in progress (attempt $n)"
    exit 1
  fi
  max="$2"; shift 3
  printf 'holder=%s\ncmd=%s\nstart=%s\nmax_s=%s\nphase=stopped\nboxes=%s\ngroups=S4\nhold=borrow-%s\n' \
    "$$" "$*" "$(date +%s)" "$max" "$target" "$target" > "$LAYOUT/borrow.$target"
  trap 'rm -f "$LAYOUT/borrow.$target"' EXIT
  "$@"
fi
"#,
                counter_file.display()
            ),
        );

        let deadline = unix_now_s() + 600;
        let orig_rel = layout.join(".ui-lease-studio4-retry.release");
        let mut initial = BTreeMap::new();
        initial.insert(
            "S4".to_string(),
            PersistedUiLease {
                box_name: "studio4".to_string(),
                group_name: "S4".to_string(),
                owner: "retry-user".to_string(),
                deadline,
                release_path: orig_rel.to_string_lossy().to_string(),
                manual: true,
            },
        );
        atomic_write_json(&ui_leases_ledger_path(&layout), &initial, Some(0o600)).unwrap();

        let (_tx, rx) = watch::channel(false);
        let (summary, handles) = reconcile_ui_leases_with_timing(
            &layout,
            rx,
            Duration::from_millis(50),
            Duration::from_secs(5),
            None,
        );
        assert_eq!(summary.reacquire_scheduled, 1);
        for h in handles {
            h.await.unwrap();
        }

        let attempts: u32 = fs::read_to_string(&counter_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(attempts, 3, "expected 2 transient 409s then success on 3rd attempt");
        let (_, info) = read_borrow_with_id(&layout, "S4").expect("borrow must succeed on retry");
        assert_eq!(info.lessee.as_deref(), Some("retry-user"));

        let _ = release_lease(&layout, &script, "studio4", "S4");
        for _ in 0..80 {
            if read_borrow_with_id(&layout, "S4").is_none() {
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    #[tokio::test]
    async fn reconcile_aborts_immediately_when_release_lease_runs_mid_retry() {
        let base = TempDir::new().unwrap();
        let layout = base.path().join("layout");
        fs::create_dir(&layout).unwrap();
        let counter_file = layout.join("attempts-abort.txt");
        let script = write_fake_script(
            base.path(),
            &format!(
                r#"#!/bin/bash
set -euo pipefail
COUNT_FILE="{}"
n=$(($(cat "$COUNT_FILE" 2>/dev/null || echo 0) + 1))
echo "$n" > "$COUNT_FILE"
echo "BORROW-REFUSED return still in progress"
exit 1
"#,
                counter_file.display()
            ),
        );

        let deadline = unix_now_s() + 600;
        let orig_rel = layout.join(".ui-lease-studio4-abort.release");
        let mut initial = BTreeMap::new();
        initial.insert(
            "S4".to_string(),
            PersistedUiLease {
                box_name: "studio4".to_string(),
                group_name: "S4".to_string(),
                owner: "sam".to_string(),
                deadline,
                release_path: orig_rel.to_string_lossy().to_string(),
                manual: false,
            },
        );
        atomic_write_json(&ui_leases_ledger_path(&layout), &initial, Some(0o600)).unwrap();

        let (_tx, rx) = watch::channel(false);
        let (summary, handles) = reconcile_ui_leases_with_timing(
            &layout,
            rx,
            Duration::from_millis(80),
            Duration::from_secs(10),
            None,
        );
        assert_eq!(summary.reacquire_scheduled, 1);

        // Wait until first attempt fires, then release mid-retry.
        for _ in 0..40 {
            if counter_file.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let rel = release_lease(&layout, &script, "studio4", "S4").unwrap();
        assert_eq!(rel["already_released"], true);
        assert!(load_ui_leases(&layout).is_empty());

        let started = Instant::now();
        for h in handles {
            h.await.unwrap();
        }
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "retry loop must abort promptly after release_lease (took {:?})",
            started.elapsed()
        );
        assert!(read_borrow_with_id(&layout, "S4").is_none());
    }

    #[tokio::test]
    async fn reconcile_skips_live_holder_prunes_expired_and_sentinel_and_preserves_dead_stopped_ui() {
        let base = TempDir::new().unwrap();
        let layout = base.path().join("layout");
        fs::create_dir(&layout).unwrap();
        let counter_file = layout.join("borrow-invocations.txt");
        let script = write_fake_script(
            base.path(),
            &format!(
                r#"#!/bin/bash
set -euo pipefail
LAYOUT="$(dirname "$0")/layout"
COUNT_FILE="{}"
cmd="$1"; target="$2"; shift 2
if [ "$cmd" = "borrow" ]; then
  n=$(($(cat "$COUNT_FILE" 2>/dev/null || echo 0) + 1))
  echo "$n" > "$COUNT_FILE"
  max="$2"; shift 3
  group="S1"
  [ "$target" = "studio2" ] && group="S2"
  [ "$target" = "studio3" ] && group="S3"
  [ "$target" = "studio4" ] && group="S4"
  printf 'holder=%s\ncmd=%s\nstart=%s\nmax_s=%s\nphase=stopped\nboxes=%s\ngroups=%s\nhold=borrow-%s\n' \
    "$$" "$*" "$(date +%s)" "$max" "$target" "$group" "$target" > "$LAYOUT/borrow.$target"
  trap 'rm -f "$LAYOUT/borrow.$target"' EXIT
  "$@"
elif [ "$cmd" = "return" ]; then
  rm -f "$LAYOUT/borrow.$target"
fi
"#,
                counter_file.display()
            ),
        );

        // S1: genuinely live UI lease (acquired normally).
        acquire_lease(&layout, &script, "studio1", "S1", Some("live-owner"), Some(900))
            .expect("S1 live acquire");
        let count_after_s1: u32 = fs::read_to_string(&counter_file).unwrap().trim().parse().unwrap();
        assert_eq!(count_after_s1, 1);

        // S2: dead-holder phase=stopped UI borrow kept across reboot by ds41-tp2x2.sh.
        let s2_rel = layout.join(".ui-lease-studio2-rebooted.release");
        fs::write(
            layout.join("borrow.studio2"),
            format!(
                "holder=999999\nphase=stopped\ngroups=S2\nboxes=studio2\nstart=100\nmax_s=900\ncmd=/bin/sh -c '...' ui-lease:sam {} {}\n",
                s2_rel.display(),
                unix_now_s() + 900
            ),
        )
        .unwrap();

        // S3: expired entry (deadline in the past).
        let s3_rel = layout.join(".ui-lease-studio3-expired.release");
        // S4: sentinel-released entry (.release already exists).
        let s4_rel = layout.join(".ui-lease-studio4-released.release");
        fs::write(&s4_rel, "").unwrap();

        // Write all 4 into .ui-leases.json (preserving S1 from acquire_lease).
        let mut ledger = load_ui_leases(&layout);
        ledger.insert(
            "S2".to_string(),
            PersistedUiLease {
                box_name: "studio2".to_string(),
                group_name: "S2".to_string(),
                owner: "sam".to_string(),
                deadline: unix_now_s() + 900,
                release_path: s2_rel.to_string_lossy().to_string(),
                manual: false,
            },
        );
        ledger.insert(
            "S3".to_string(),
            PersistedUiLease {
                box_name: "studio3".to_string(),
                group_name: "S3".to_string(),
                owner: "old".to_string(),
                deadline: unix_now_s().saturating_sub(10),
                release_path: s3_rel.to_string_lossy().to_string(),
                manual: false,
            },
        );
        ledger.insert(
            "S4".to_string(),
            PersistedUiLease {
                box_name: "studio4".to_string(),
                group_name: "S4".to_string(),
                owner: "done".to_string(),
                deadline: unix_now_s() + 900,
                release_path: s4_rel.to_string_lossy().to_string(),
                manual: false,
            },
        );
        atomic_write_json(&ui_leases_ledger_path(&layout), &ledger, Some(0o600)).unwrap();

        let (_tx, rx) = watch::channel(false);
        let (summary, handles) = reconcile_ui_leases_with_timing(
            &layout,
            rx,
            Duration::from_millis(50),
            Duration::from_secs(2),
            None,
        );
        assert!(handles.is_empty(), "none of S1..S4 should need re-acquire");
        assert_eq!(summary.pruned, 2, "S3 (expired) and S4 (sentinel) must be pruned");
        assert_eq!(summary.kept_live, 1, "S1 live holder must be left alone");
        assert_eq!(summary.kept_stopped, 1, "S2 dead-holder phase=stopped UI borrow must stay held");
        assert_eq!(summary.reacquire_scheduled, 0);

        // No extra borrow script invocations happened.
        let count_after: u32 = fs::read_to_string(&counter_file).unwrap().trim().parse().unwrap();
        assert_eq!(count_after, 1);

        // Pruned ledger must keep only S1 and S2.
        let remaining = load_ui_leases(&layout);
        assert_eq!(remaining.len(), 2);
        assert!(remaining.contains_key("S1"));
        assert!(remaining.contains_key("S2"));
        assert!(!remaining.contains_key("S3"));
        assert!(!remaining.contains_key("S4"));

        // S2 dead-holder borrow must still be cleanly releasable via sentinel+return.
        let rel_s2 = release_lease(&layout, &script, "studio2", "S2").unwrap();
        assert_eq!(rel_s2["method"], "sentinel+return");
        assert!(!load_ui_leases(&layout).contains_key("S2"));

        // Clean up S1 live borrow.
        let _ = release_lease(&layout, &script, "studio1", "S1");
        for _ in 0..80 {
            if read_borrow_with_id(&layout, "S1").is_none()
                && read_borrow_with_id(&layout, "S2").is_none()
            {
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }
}
