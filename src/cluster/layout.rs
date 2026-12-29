//! Layout dir state (drain/borrow/switch.on/fetch.on/tp4.*/switch.n), members, window_ports (owned by V2-U6).

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::types::{BackendSpec, ClusterConfig, RdmaLinkConfig, SwitcherConfig};
use crate::util::{http_raw_request, lock_unpoisoned, HttpRawReq};

/// TTL for cached window-server metrics probes (matches `ds41-router.py` `WINDOW_TTL_S`).
pub const WINDOW_TTL_S: f64 = 5.0;

/// Per-port HTTP timeout when probing window ports (matches `ds41-router.py` `WINDOW_PROBE_S`).
pub const WINDOW_PROBE_S: f64 = 0.5;

/// Parsed metadata from a `layout_dir/borrow.*` file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BorrowInfo {
    pub phase: Option<String>,
    pub start: Option<i64>,
    pub max_s: Option<i64>,
    pub fails: i64,
    pub holder: Option<i64>,
    pub hold: Option<String>,
    pub cmd: Option<String>,
    pub owner: Option<String>,
    pub lessee: Option<String>,
}

impl BorrowInfo {
    /// The borrower has stopped the box's server, so nothing can be exported from it.
    pub fn is_stopped(&self) -> bool {
        self.phase.as_deref() == Some("stopped")
    }
}

/// Parsed metadata from `layout_dir/switch.pinned`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SwitchPin {
    pub since: Option<f64>,
    pub reason: String,
}

fn parse_borrow_kv(raw: &str) -> HashMap<String, String> {
    raw.lines()
        .filter_map(|line| line.split_once('='))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn int_or_none(val: Option<&String>) -> Option<i64> {
    val.and_then(|s| s.trim().parse::<i64>().ok())
}

fn truncate_utf8(s: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (i, ch) in s.chars().enumerate() {
        if i >= max_chars {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

fn sanitize_borrow_cmd(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut out: Vec<String> = Vec::new();
    let mut redact_next = false;
    for tok in trimmed.split_whitespace() {
        if redact_next {
            out.push("[REDACTED]".to_string());
            redact_next = false;
            continue;
        }
        let lower = tok.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "--api-key" | "--key" | "--token" | "--secret" | "--password"
        ) {
            out.push(tok.to_string());
            redact_next = true;
            continue;
        }
        if let Some((k, _)) = tok.split_once('=') {
            let kl = k.to_ascii_lowercase();
            if kl.contains("key")
                || kl.contains("token")
                || kl.contains("secret")
                || kl.contains("pass")
            {
                out.push(format!("{k}=[REDACTED]"));
                continue;
            }
        }
        out.push(tok.to_string());
    }
    let joined = out.join(" ");
    (!joined.is_empty()).then(|| truncate_utf8(&joined, 200))
}

/// Extract a custom `HOLD_PREFIX` name from a `borrow.<box>` `hold=` tag
/// (e.g. `sushi-media-studio3` -> `Some("sushi-media")`, `borrow-studio1` -> `None`).
fn extract_hold_name(hold: Option<&str>) -> Option<String> {
    let mut s = hold.map(str::trim).filter(|s| !s.is_empty())?;
    if let Some((prefix, suffix)) = s.rsplit_once("-recovery-") {
        if !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()) {
            s = prefix;
        }
    }
    loop {
        if let Some((prefix, last)) = s.rsplit_once('-') {
            if last.starts_with("studio")
                && last.len() == 7
                && matches!(last.as_bytes()[6], b'1'..=b'4')
            {
                s = prefix;
                continue;
            }
            if !last.is_empty() && last.bytes().all(|b| b.is_ascii_digit()) {
                s = prefix;
                continue;
            }
        }
        break;
    }
    let name = s.trim_matches('-').trim();
    if name.is_empty() || matches!(name, "borrow" | "hold") {
        return None;
    }
    Some(truncate_utf8(name, 80))
}

fn infer_borrow_lessee(
    owner: Option<&str>,
    cmd: Option<&str>,
    hold: Option<&str>,
    holder: Option<i64>,
) -> Option<String> {
    if let Some(o) = owner.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(truncate_utf8(o, 80));
    }
    if let Some(c) = cmd {
        if let Some(ui_owner) = crate::cluster::lease::extract_ui_owner(c) {
            return Some(truncate_utf8(&ui_owner, 80));
        }
    }
    if let Some(name) = extract_hold_name(hold) {
        return Some(name);
    }
    if let Some(c) = cmd {
        if c.contains("sprint-lease") {
            return Some("sprint-lease".to_string());
        }
        for tok in c.split_whitespace() {
            let clean = tok.trim_matches(|ch: char| {
                matches!(ch, '"' | '\'' | ';' | '(' | ')' | ',' | '[' | ']')
            });
            if clean.ends_with(".sh") || clean.ends_with(".py") {
                if let Some(base) = clean.rsplit('/').next().filter(|s| !s.is_empty()) {
                    return Some(truncate_utf8(base, 80));
                }
            }
        }
        for tok in c.split_whitespace() {
            let clean = tok.trim_matches(|ch: char| matches!(ch, '"' | '\'' | ';'));
            let base = clean.rsplit('/').next().unwrap_or(clean);
            if base.is_empty()
                || base.starts_with('-')
                || base.contains('=')
                || matches!(
                    base,
                    "bash" | "sh" | "zsh" | "env" | "nohup" | "exec" | "sudo" | "timeout"
                )
            {
                continue;
            }
            return Some(truncate_utf8(base, 80));
        }
    }
    if let Some(h) = hold.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(truncate_utf8(h, 80));
    }
    holder.map(|pid| format!("pid {pid}"))
}

fn borrow_from_kv(kv: &HashMap<String, String>) -> BorrowInfo {
    let phase = kv.get("phase").filter(|s| !s.is_empty()).cloned();
    let hold = kv
        .get("hold")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|s| truncate_utf8(s, 80));
    let cmd = kv.get("cmd").and_then(|s| sanitize_borrow_cmd(s));
    let owner = ["owner", "who", "by", "label", "reason"]
        .iter()
        .find_map(|k| {
            kv.get(*k)
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(|s| truncate_utf8(s, 80))
        });
    let holder = int_or_none(kv.get("holder"));
    let lessee = infer_borrow_lessee(owner.as_deref(), cmd.as_deref(), hold.as_deref(), holder);
    BorrowInfo {
        phase,
        start: int_or_none(kv.get("start")),
        max_s: int_or_none(kv.get("max_s")),
        fails: int_or_none(kv.get("fails")).unwrap_or(0),
        holder,
        hold,
        cmd,
        owner,
        lessee,
    }
}

/// Read borrow file ID and metadata for `group` from `layout_dir/borrow.*` using plain `std::fs`.
pub fn read_borrow_with_id(layout_dir: &Path, group: &str) -> Option<(String, BorrowInfo)> {
    let rd = fs::read_dir(layout_dir).ok()?;
    let mut entries: Vec<String> = rd
        .filter_map(|e| e.ok())
        .filter_map(|e| e.file_name().into_string().ok())
        .collect();
    entries.sort();

    let direct_name = format!("borrow.{group}");
    for fn_name in entries {
        if !fn_name.starts_with("borrow.") || fn_name.ends_with(".lock") || fn_name.contains(".tmp")
        {
            continue;
        }
        let Ok(raw) = fs::read_to_string(layout_dir.join(&fn_name)) else {
            continue;
        };
        let kv = parse_borrow_kv(&raw);
        let groups: Vec<&str> = kv
            .get("groups")
            .map(|s| s.as_str())
            .unwrap_or("")
            .split([',', ' '])
            .filter(|g| !g.is_empty())
            .collect();
        if groups.contains(&group) || (groups.is_empty() && fn_name == direct_name) {
            let borrow_id = fn_name
                .strip_prefix("borrow.")
                .unwrap_or(&fn_name)
                .to_string();
            return Some((borrow_id, borrow_from_kv(&kv)));
        }
    }
    None
}

/// Read borrow state for `group` from `layout_dir/borrow.*` using plain `std::fs` (no FSEvents).
pub fn read_borrow(layout_dir: &Path, group: &str) -> Option<BorrowInfo> {
    read_borrow_with_id(layout_dir, group).map(|(_, info)| info)
}

/// True if `layout_dir/drain.<group>` exists.
pub fn has_drain_file(layout_dir: &Path, group: &str) -> bool {
    fs::metadata(layout_dir.join(format!("drain.{group}"))).is_ok()
}

/// True if `layout_dir/sleep.<group>` exists (written by `IdleSleepController`).
pub fn has_sleep_marker(layout_dir: &Path, group: &str) -> bool {
    fs::metadata(layout_dir.join(format!("sleep.{group}"))).is_ok()
}

/// Write `layout_dir/sleep.<group>` with its Unix dispatch timestamp so `ds41-tp2x2.sh reconcile`
/// and router restarts preserve sleep state and honor the teardown settle window.
pub fn write_sleep_marker(layout_dir: &Path, group: &str) -> std::io::Result<()> {
    write_sleep_marker_ts(layout_dir, group, crate::types::unix_now_s())
}

/// Write `layout_dir/sleep.<group>` recording an explicit Unix timestamp `ts_s`.
pub fn write_sleep_marker_ts(layout_dir: &Path, group: &str, ts_s: f64) -> std::io::Result<()> {
    let body = format!("{ts_s:.3}\n");
    crate::util::atomic_write_bytes(
        &layout_dir.join(format!("sleep.{group}")),
        body.as_bytes(),
        None,
    )
}

/// Read the dispatch Unix timestamp stored in `layout_dir/sleep.<group>`, falling back to mtime.
pub fn read_sleep_marker_ts(layout_dir: &Path, group: &str) -> Option<f64> {
    let path = layout_dir.join(format!("sleep.{group}"));
    if let Ok(text) = fs::read_to_string(&path) {
        if let Ok(ts) = text.trim().parse::<f64>() {
            if ts.is_finite() && ts > 0.0 {
                return Some(ts);
            }
        }
    }
    fs::metadata(&path)
        .ok()?
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|d| d.as_secs_f64())
}

/// Remove `layout_dir/sleep.<group>` if present.
pub fn remove_sleep_marker(layout_dir: &Path, group: &str) {
    let _ = fs::remove_file(layout_dir.join(format!("sleep.{group}")));
}

/// True if `group` is drained via `drain.<group>` or borrowed via `borrow.*`.
pub fn is_drained(layout_dir: &Path, group: &str) -> bool {
    has_drain_file(layout_dir, group) || read_borrow(layout_dir, group).is_some()
}

/// True if `layout_dir/switch.on` exists.
pub fn switch_on(layout_dir: &Path) -> bool {
    fs::metadata(layout_dir.join("switch.on")).is_ok()
}

/// True if `layout_dir/fetch.on` exists.
pub fn fetch_on(layout_dir: &Path) -> bool {
    fs::metadata(layout_dir.join("fetch.on")).is_ok()
}

fn read_width_file(layout_dir: &Path, name: &str) -> Result<Option<i64>, String> {
    match fs::read_to_string(layout_dir.join(name)) {
        Ok(raw) => {
            let trimmed = raw.trim();
            trimmed
                .parse::<i64>()
                .map(Some)
                .map_err(|e| format!("invalid {name} {trimmed:?}: {e}"))
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("unreadable {name}: {e}")),
    }
}

/// Read `layout_dir/tp<size>.max_prompt_tokens`.
/// Returns `Ok(None)` if missing, `Ok(Some(limit))` if valid, or `Err(reason)` if unreadable/malformed.
pub fn read_width_max_prompt_tokens(layout_dir: &Path, size: u32) -> Result<Option<usize>, String> {
    read_width_file(layout_dir, &format!("tp{size}.max_prompt_tokens"))
        .map(|v| v.map(|n| n.max(0) as usize))
}

/// Read `layout_dir/tp<size>.floor_mib`.
/// Returns `Ok(None)` if missing, `Ok(Some(mib))` if valid, or `Err(reason)` if unreadable/malformed.
pub fn read_width_floor_mib(layout_dir: &Path, size: u32) -> Result<Option<u64>, String> {
    read_width_file(layout_dir, &format!("tp{size}.floor_mib")).map(|v| v.map(|n| n.max(0) as u64))
}

/// Read `layout_dir/tp4.max_prompt_tokens`.
pub fn read_tp4_max_prompt_tokens(layout_dir: &Path) -> Result<Option<usize>, String> {
    read_width_max_prompt_tokens(layout_dir, 4)
}

/// Read `layout_dir/tp4.floor_mib`.
pub fn read_tp4_floor_mib(layout_dir: &Path) -> Result<Option<u64>, String> {
    read_width_floor_mib(layout_dir, 4)
}

/// A fixed TP group from `cluster.switcher.groups`. Rank is the position in `members`; rank 0 leads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwitchGroup {
    pub name: String,
    pub members: Vec<String>,
    pub coordinator: String,
}

impl SwitchGroup {
    pub fn leader(&self) -> &str {
        self.members.first().map(String::as_str).unwrap_or("")
    }

    pub fn size(&self) -> u32 {
        self.members.len() as u32
    }

    pub fn rank_of(&self, backend: &str) -> Option<usize> {
        self.members.iter().position(|m| m == backend)
    }

    pub fn contains(&self, backend: &str) -> bool {
        self.rank_of(backend).is_some()
    }

    pub fn role_of(&self, backend: &str) -> &'static str {
        if self.leader() == backend {
            "leader"
        } else {
            "follower"
        }
    }

    pub fn overlaps(&self, other: &SwitchGroup) -> bool {
        self.members.iter().any(|m| other.contains(m))
    }
}

/// Configured groups in name order; empty when the config keeps the 2-state controller.
pub fn resolve_switch_groups(cfg: &SwitcherConfig) -> Vec<SwitchGroup> {
    cfg.groups
        .iter()
        .flatten()
        .filter(|(_, g)| g.members.len() >= 2)
        .map(|(name, g)| SwitchGroup {
            name: name.clone(),
            members: g.members.clone(),
            coordinator: g.coordinator.clone(),
        })
        .collect()
}

/// JACCL device matrix for a group: row `i`, column `j` is the RDMA device (or ordered array of
/// devices when multiple cables connect the pair, `preferred: true` first) the box at rank `i`
/// uses to reach rank `j`. `null` on the diagonal and where `rdma_links` has no cable.
pub fn group_device_matrix(member_boxes: &[String], links: &[RdmaLinkConfig]) -> Value {
    let device = |src: &String, dst: &String| {
        let matched = RdmaLinkConfig::match_all_for_pair(links, src, dst);
        match matched.len() {
            0 => Value::Null,
            1 => Value::from(matched[0].0),
            _ => Value::Array(matched.into_iter().map(|(dev, _, _, _)| Value::from(dev)).collect()),
        }
    };
    let rows = member_boxes.iter().enumerate().map(|(i, src)| {
        let row = member_boxes.iter().enumerate().map(|(j, dst)| {
            if i == j {
                Value::Null
            } else {
                device(src, dst)
            }
        });
        Value::Array(row.collect())
    });
    Value::Array(rows.collect())
}

/// True if `layout_dir/switch.pinned` exists (even if unreadable, to fail closed).
pub fn pin_on_disk(layout_dir: &Path) -> bool {
    match fs::metadata(layout_dir.join("switch.pinned")) {
        Err(e) if e.kind() == ErrorKind::NotFound => false,
        Ok(_) | Err(_) => true,
    }
}

/// Read `layout_dir/switch.pinned`. Unreadable or invalid files still return a `SwitchPin` so switching stays blocked.
pub fn read_switch_pinned(layout_dir: &Path) -> Option<SwitchPin> {
    let unreadable = |why: String| SwitchPin {
        since: None,
        reason: format!("unreadable switch.pinned: {why}"),
    };
    let raw = match fs::read_to_string(layout_dir.join("switch.pinned")) {
        Ok(raw) => raw,
        Err(e) if e.kind() == ErrorKind::NotFound => return None,
        Err(e) => return Some(unreadable(e.to_string())),
    };
    let val = match serde_json::from_str::<Value>(&raw) {
        Ok(val) => val,
        Err(e) => return Some(unreadable(e.to_string())),
    };
    let reason = val.get("reason").and_then(Value::as_str);
    let since = val.get("since").and_then(Value::as_f64);
    Some(match (reason, since) {
        (Some(reason), Some(since)) => SwitchPin {
            since: Some(since),
            reason: reason.to_string(),
        },
        _ => unreadable("invalid pin".to_string()),
    })
}

/// Read `layout_dir/switch.n`. Missing file returns `Ok(0)`.
pub fn read_switch_n(layout_dir: &Path) -> Result<u64, String> {
    let path = layout_dir.join("switch.n");
    match fs::read_to_string(&path) {
        Ok(raw) => raw
            .trim()
            .parse::<u64>()
            .map_err(|e| format!("invalid switch.n: {}", e)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(0),
        Err(e) => Err(format!("unreadable switch.n: {}", e)),
    }
}

/// Remove `layout_dir/switch.on` if present.
pub fn remove_switch_on(layout_dir: &Path) -> std::io::Result<()> {
    match fs::remove_file(layout_dir.join("switch.on")) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Build `/stats.json["layout"][group]` object matching `ds41-router.py:2036-2044` plus lessee metadata.
pub fn group_layout_stats(layout_dir: &Path, group: &str) -> Value {
    let borrow_entry = read_borrow_with_id(layout_dir, group);
    let ui_lease = borrow_entry
        .as_ref()
        .is_some_and(|(id, info)| {
            crate::cluster::lease::is_ui_borrow(layout_dir, id, info.cmd.as_deref())
        });
    let borrow = borrow_entry.map(|(_, info)| info);
    let mut stats = json!({
        "borrowed": borrow.is_some(),
        "drained": has_drain_file(layout_dir, group),
        "ui_lease": ui_lease,
    });
    if let (Some(stats), Ok(Value::Object(fields))) = (
        stats.as_object_mut(),
        serde_json::to_value(borrow.unwrap_or_default()),
    ) {
        stats.extend(fields);
    }
    stats
}

/// Build full `/stats.json["layout"]` map across all configured groups.
pub fn layout_stats_map(layout_dir: &Path, groups: &[String]) -> Value {
    let stats = groups
        .iter()
        .map(|g| (g.clone(), group_layout_stats(layout_dir, g)));
    Value::Object(stats.collect())
}

/// Resolve group -> member box names, defaulting from `backends[].box_name` unless overridden in `cluster.members`.
pub fn resolve_members(
    cluster: &ClusterConfig,
    backends: &[BackendSpec],
) -> BTreeMap<String, Vec<String>> {
    let mut members = BTreeMap::new();
    for b in backends {
        if let Some(boxes) = cluster.members.get(&b.name) {
            if !boxes.is_empty() {
                members.insert(b.name.clone(), boxes.clone());
                continue;
            }
        }
        let default_box = if b.box_name.is_empty() {
            b.name.clone()
        } else {
            b.box_name.clone()
        };
        members.insert(b.name.clone(), vec![default_box]);
    }
    for (group, boxes) in &cluster.members {
        if !members.contains_key(group) && !boxes.is_empty() {
            members.insert(group.clone(), boxes.clone());
        }
    }
    members
}

#[derive(Debug, Clone)]
struct WindowCacheEntry {
    fetched_at: Instant,
    hit: Option<(u16, Vec<u8>, String)>,
}

/// Resolves `/metrics.json?node=<box>` for TP workers (`404 follows`) and borrowed `window_ports` (cached 5 s).
pub struct WindowProber {
    layout_dir: PathBuf,
    members: BTreeMap<String, Vec<String>>,
    node_addrs: BTreeMap<String, String>,
    window_ports: Vec<u16>,
    backends: Vec<BackendSpec>,
    api_key: Option<String>,
    cache: Mutex<HashMap<String, WindowCacheEntry>>,
    ttl: Duration,
    probe_timeout: Duration,
}

impl WindowProber {
    pub fn new(
        layout_dir: PathBuf,
        members: BTreeMap<String, Vec<String>>,
        node_addrs: BTreeMap<String, String>,
        window_ports: Vec<u16>,
        backends: Vec<BackendSpec>,
        api_key: Option<String>,
    ) -> Self {
        Self {
            layout_dir,
            members,
            node_addrs,
            window_ports,
            backends,
            api_key,
            cache: Mutex::new(HashMap::new()),
            ttl: Duration::from_secs_f64(WINDOW_TTL_S),
            probe_timeout: Duration::from_secs_f64(WINDOW_PROBE_S),
        }
    }

    pub fn from_config(
        cluster: &ClusterConfig,
        backends: &[BackendSpec],
        api_key: Option<String>,
    ) -> Self {
        let members = resolve_members(cluster, backends);
        Self::new(
            PathBuf::from(&cluster.layout_dir),
            members,
            cluster.node_addrs.clone(),
            cluster.window_ports.clone(),
            backends.to_vec(),
            api_key,
        )
    }

    /// Probe `node_addrs[box_name]` across `window_ports`, caching result (including `None`) for 5 s.
    /// Unknown `box_name` values not present in `node_addrs` return `None` immediately without
    /// populating the cache (preventing unbounded memory growth from arbitrary `?node=` queries).
    pub async fn probe_window_server(&self, box_name: &str) -> Option<(u16, Vec<u8>, String)> {
        let addr = self.node_addrs.get(box_name)?;
        let now = Instant::now();
        {
            let guard = lock_unpoisoned(&self.cache);
            if let Some(entry) = guard.get(box_name) {
                if now.saturating_duration_since(entry.fetched_at) < self.ttl {
                    return entry.hit.clone();
                }
            }
        }

        let mut found = None;
        for &port in &self.window_ports {
            let target = format_host_port(addr, port);
            let (status, body, ctype) =
                fetch_metrics(&target, self.api_key.as_deref(), self.probe_timeout).await;
            if status == StatusCode::OK.as_u16() {
                found = Some((status, body, ctype));
                break;
            }
        }

        let inserted_at = Instant::now();
        let mut guard = lock_unpoisoned(&self.cache);
        guard.retain(|_, entry| inserted_at.saturating_duration_since(entry.fetched_at) < self.ttl);
        guard.insert(
            box_name.to_string(),
            WindowCacheEntry {
                fetched_at: inserted_at,
                hit: found.clone(),
            },
        );
        found
    }

    /// Resolve `/metrics.json?node=<box_name>` matching `ds41-router.py:4155-4183`.
    pub async fn resolve_node_metrics(&self, box_name: &str) -> (u16, Vec<u8>, String) {
        let group = self
            .members
            .iter()
            .find(|(_, boxes)| boxes.iter().any(|b| b == box_name))
            .map(|(g, _)| g.clone());

        let is_borrowed = group
            .as_deref()
            .is_some_and(|g| read_borrow(&self.layout_dir, g).is_some());

        if group.is_none() || is_borrowed {
            return self.window_metrics(box_name, group.as_deref()).await;
        }

        let group_name = group.expect("checked Some above");
        let leader = self.members[&group_name][0].as_str();
        if box_name != leader {
            return json_err(404, "worker", box_name, Some(leader));
        }

        let Some(backend) = self.backends.iter().find(|b| b.name == group_name) else {
            return json_err(404, "unknown node", box_name, None);
        };

        let (status, data, ctype) =
            fetch_metrics(&backend.addr(), self.api_key.as_deref(), self.probe_timeout).await;
        if status == 502 {
            return json_err(503, "down", box_name, None);
        }
        (status, data, ctype)
    }

    async fn window_metrics(&self, box_name: &str, group: Option<&str>) -> (u16, Vec<u8>, String) {
        if let Some(hit) = self.probe_window_server(box_name).await {
            return hit;
        }
        let Some(g) = group else {
            return json_err(404, "unknown node", box_name, None);
        };
        let leader = self.members[g][0].as_str();
        if box_name != leader && self.probe_window_server(leader).await.is_some() {
            return json_err(404, "worker", box_name, Some(leader));
        }
        json_err(503, "borrowed", box_name, None)
    }
}

/// `{"error", "node"[, "follows"]}` reply for `/metrics.json?node=`.
fn json_err(status: u16, error: &str, node: &str, follows: Option<&str>) -> (u16, Vec<u8>, String) {
    let mut body = json!({ "error": error, "node": node });
    if let Some(leader) = follows {
        body["follows"] = json!(leader);
    }
    let body = serde_json::to_vec(&body).unwrap_or_default();
    (status, body, "application/json".to_string())
}

fn format_host_port(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

async fn fetch_metrics(
    addr: &str,
    api_key: Option<&str>,
    timeout: Duration,
) -> (u16, Vec<u8>, String) {
    let auth = api_key.map(|key| format!("Bearer {key}"));
    let header = auth.as_deref().map(|value| ("Authorization", value));
    let req = HttpRawReq {
        method: Method::GET,
        path: "/metrics.json",
        host_hdr: addr,
        headers: header.as_slice(),
        body: Bytes::new(),
        max_body_bytes: 16 * 1024 * 1024,
        timeout,
        connect_timeout: None,
        nodelay: false,
        tls: None,
    };
    let Ok(resp) = http_raw_request(addr, &req).await else {
        return (502, Vec::new(), "application/json".to_string());
    };
    let content_type = resp
        .content_type
        .as_ref()
        .and_then(|value| value.to_str().ok())
        .unwrap_or("application/json");
    (resp.status, resp.body.to_vec(), content_type.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::atomic_write_bytes;
    use crate::cluster::switcher::write_restart_marker;
    use std::convert::Infallible;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use http_body_util::Full;
    use hyper::server::conn::http1 as server_http1;
    use hyper::service::service_fn;
    use hyper::Response;
    use hyper_util::rt::TokioIo;
    use tempfile::TempDir;

    #[test]
    fn infer_borrow_lessee_prefers_custom_hold_prefix_over_sprint_lease() {
        assert_eq!(
            infer_borrow_lessee(
                None,
                Some("bash -c touch $HOME/.local/state/sprint-lease/studio3.ready"),
                Some("sushi-media-studio3"),
                Some(1234),
            ),
            Some("sushi-media".to_string())
        );
        assert_eq!(
            infer_borrow_lessee(
                None,
                Some("bash -c touch $HOME/.local/state/sprint-lease/studio1.ready"),
                Some("borrow-studio1"),
                Some(1234),
            ),
            Some("sprint-lease".to_string())
        );
        assert_eq!(
            extract_hold_name(Some("gta6-port-studio2-recovery-16483")),
            Some("gta6-port".to_string())
        );
        assert_eq!(extract_hold_name(Some("borrow-studio2-recovery-16483")), None);
    }
    use tokio::net::TcpListener;

    fn make_backend(name: &str, url: &str, box_name: &str) -> BackendSpec {
        let parsed = crate::util::parse_http_url(url).unwrap();
        BackendSpec {
            name: name.to_string(),
            url: url.to_string(),
            scheme: parsed.scheme,
            host: parsed.host,
            port: parsed.port,
            box_name: box_name.to_string(),
            mem_total_gb: None,
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        }
    }

    async fn spawn_metrics_server(
        status: u16,
        body: &'static str,
        hits: Arc<AtomicUsize>,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&hits);
                tokio::spawn(async move {
                    let svc = service_fn(move |_req| {
                        hits.fetch_add(1, Ordering::SeqCst);
                        async move {
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(status)
                                    .header("Content-Type", "application/json; charset=utf-8")
                                    .body(Full::new(Bytes::from_static(body.as_bytes())))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = server_http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        (port, handle)
    }

    #[test]
    fn borrow_drain_and_flags() {
        let dir = TempDir::new().unwrap();
        let p = dir.path();

        assert!(!is_drained(p, "A"));
        assert!(!switch_on(p));
        assert!(!fetch_on(p));

        fs::write(p.join("switch.on"), "").unwrap();
        fs::write(p.join("fetch.on"), "").unwrap();
        assert!(switch_on(p));
        assert!(fetch_on(p));

        // Malformed / empty borrow.A still counts as borrowed & drained.
        fs::write(p.join("borrow.A"), "garbage\n").unwrap();
        let info = read_borrow(p, "A").unwrap();
        assert_eq!(info.phase, None);
        assert_eq!(info.fails, 0);
        assert!(is_drained(p, "A"));
        assert!(!has_drain_file(p, "A"));

        // Multi-group borrow file.
        fs::write(
            p.join("borrow.claim1"),
            "phase=stopped\ngroups=B,C\nstart=100\nmax_s=300\nfails=2\nholder=42\n",
        )
        .unwrap();
        let b_info = read_borrow(p, "B").unwrap();
        assert_eq!(b_info.phase.as_deref(), Some("stopped"));
        assert_eq!(b_info.start, Some(100));
        assert_eq!(b_info.max_s, Some(300));
        assert_eq!(b_info.fails, 2);
        assert_eq!(b_info.holder, Some(42));
        assert!(read_borrow(p, "C").is_some());
        assert!(read_borrow(p, "D").is_none());

        fs::write(p.join("drain.D"), "").unwrap();
        assert!(has_drain_file(p, "D"));
        assert!(is_drained(p, "D"));

        let stats = group_layout_stats(p, "B");
        assert_eq!(stats["borrowed"], true);
        assert_eq!(stats["drained"], false);
        assert_eq!(stats["phase"], "stopped");
        assert_eq!(stats["holder"], 42);
        assert_eq!(stats["lessee"], "pid 42");
    }

    #[test]
    fn borrow_lessee_and_secret_redaction() {
        let dir = TempDir::new().unwrap();
        let p = dir.path();

        fs::write(
            p.join("borrow.studio4"),
            "holder=13049\ncmd=bash -c touch $HOME/.local/state/sprint-lease/studio4.ready; while [ ! -f $HOME/.local/state/sprint-lease/studio4.release ]; do sleep 1; done\nstart=1796846234\nmax_s=3600\ngroups=S4\nhold=borrow-studio4\nphase=stopped\n",
        )
        .unwrap();
        let s4 = group_layout_stats(p, "S4");
        assert_eq!(s4["borrowed"], true);
        assert_eq!(s4["hold"], "borrow-studio4");
        assert_eq!(s4["lessee"], "sprint-lease");

        fs::write(
            p.join("borrow.studio2"),
            "holder=999\ngroups=S2\ncmd=bash ~/bench/lean-window.sh --api-key supersecret TOKEN=abc123\n",
        )
        .unwrap();
        let s2 = group_layout_stats(p, "S2");
        assert_eq!(s2["lessee"], "lean-window.sh");
        let cmd = s2["cmd"].as_str().unwrap();
        assert!(!cmd.contains("supersecret"));
        assert!(!cmd.contains("abc123"));
        assert!(cmd.contains("[REDACTED]"));

        fs::write(
            p.join("borrow.studio3"),
            "holder=101\ngroups=S3\nowner=sam-bench\ncmd=bash ~/bench/foo.sh\n",
        )
        .unwrap();
        let s3 = group_layout_stats(p, "S3");
        assert_eq!(s3["owner"], "sam-bench");
        assert_eq!(s3["lessee"], "sam-bench");
    }

    #[test]
    fn tp4_limits_switch_n_0600_and_restart_dedup() {
        let dir = TempDir::new().unwrap();
        let p = dir.path();

        assert_eq!(read_tp4_max_prompt_tokens(p), Ok(None));
        assert_eq!(read_tp4_floor_mib(p), Ok(None));
        assert_eq!(read_switch_n(p), Ok(0));
        assert_eq!(read_switch_pinned(p), None);

        fs::write(p.join("tp4.max_prompt_tokens"), "4096\n").unwrap();
        assert_eq!(read_tp4_max_prompt_tokens(p), Ok(Some(4096)));
        fs::write(p.join("tp4.max_prompt_tokens"), "bad\n").unwrap();
        assert!(read_tp4_max_prompt_tokens(p).is_err());

        fs::write(p.join("tp4.floor_mib"), "16384\n").unwrap();
        assert_eq!(read_tp4_floor_mib(p), Ok(Some(16384)));

        atomic_write_bytes(&p.join("switch.n"), b"31\n", Some(0o600)).unwrap();
        assert_eq!(read_switch_n(p), Ok(31));
        #[cfg(unix)]
        {
            let mode = fs::metadata(p.join("switch.n")).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Corrupt switch.pinned still blocks switching.
        fs::write(p.join("switch.pinned"), "{bad").unwrap();
        let pin = read_switch_pinned(p).unwrap();
        assert!(pin.reason.contains("unreadable switch.pinned"));
        assert!(pin_on_disk(p));

        let valid_pin = SwitchPin {
            since: Some(1234.5),
            reason: "3 failures".to_string(),
        };
        let pin_json = serde_json::to_vec(&valid_pin).unwrap();
        atomic_write_bytes(&p.join("switch.pinned"), &pin_json, Some(0o600)).unwrap();
        assert_eq!(read_switch_pinned(p), Some(valid_pin));

        assert!(write_restart_marker(p, "studio2", "progress stalled", 7, |_| {}));
        assert!(!write_restart_marker(p, "studio2", "second reason", 8, |_| {}));
        let restart_txt = fs::read_to_string(p.join("restart.studio2")).unwrap();
        assert!(restart_txt.contains("n=7\n"));
        assert!(restart_txt.contains("reason=progress stalled\n"));
    }

    #[test]
    fn switch_groups_resolve_in_name_order_with_ranks_and_device_matrix() {
        use crate::types::SwitchGroupConfig;

        let mut cfg = crate::config::default_config().cluster.switcher;
        assert!(resolve_switch_groups(&cfg).is_empty());

        let group = |members: &[&str], coordinator: &str| SwitchGroupConfig {
            members: members.iter().map(|m| m.to_string()).collect(),
            coordinator: coordinator.to_string(),
        };
        cfg.groups = Some(BTreeMap::from([
            ("T4".to_string(), group(&["S1", "S2", "S3", "S4"], "0.0.0.0:11440")),
            ("P34".to_string(), group(&["S3", "S4"], "10.254.34.3:11444")),
            ("P12".to_string(), group(&["S1", "S2"], "10.254.12.1:11442")),
        ]));
        let groups = resolve_switch_groups(&cfg);
        assert_eq!(
            groups.iter().map(|g| g.name.as_str()).collect::<Vec<_>>(),
            vec!["P12", "P34", "T4"]
        );
        let p34 = &groups[1];
        assert_eq!((p34.leader(), p34.size()), ("S3", 2));
        assert_eq!((p34.rank_of("S3"), p34.rank_of("S4"), p34.rank_of("S1")), (Some(0), Some(1), None));
        assert_eq!((p34.role_of("S3"), p34.role_of("S4")), ("leader", "follower"));
        let t4 = &groups[2];
        assert_eq!((t4.leader(), t4.rank_of("S3")), ("S1", Some(2)));
        assert!(t4.overlaps(p34) && !groups[0].overlaps(p34));

        let link = |a: &str, a_dev: &str, b: &str, b_dev: &str| RdmaLinkConfig {
            a: a.to_string(),
            a_dev: a_dev.to_string(),
            a_ip: "10.0.0.1".to_string(),
            b: b.to_string(),
            b_dev: b_dev.to_string(),
            b_ip: "10.0.0.2".to_string(),
            preferred: false,
        };
        let mut pref_link = link("studio1", "rdma_en5", "studio2", "rdma_en5");
        pref_link.preferred = true;
        let links = vec![
            link("studio1", "rdma_en2", "studio2", "rdma_en2"),
            pref_link,
            link("studio3", "rdma_en5", "studio4", "rdma_en2"),
            link("studio1", "rdma_en3", "studio3", "rdma_en4"),
        ];
        let boxes = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        assert_eq!(
            group_device_matrix(&boxes(&["studio3", "studio4"]), &links),
            json!([[null, "rdma_en5"], ["rdma_en2", null]])
        );
        assert_eq!(
            group_device_matrix(&boxes(&["studio1", "studio2"]), &links),
            json!([[null, ["rdma_en5", "rdma_en2"]], [["rdma_en5", "rdma_en2"], null]])
        );
        assert_eq!(
            group_device_matrix(&boxes(&["studio1", "studio3", "studio4"]), &links),
            json!([[null, "rdma_en3", null], ["rdma_en4", null, "rdma_en5"], [null, "rdma_en2", null]])
        );
    }

    #[test]
    fn width_readers_cover_tp2_and_tp4_files() {
        let dir = TempDir::new().unwrap();
        let p = dir.path();
        assert_eq!(read_width_max_prompt_tokens(p, 2), Ok(None));
        assert_eq!(read_width_floor_mib(p, 2), Ok(None));
        fs::write(p.join("tp2.max_prompt_tokens"), "2048\n").unwrap();
        fs::write(p.join("tp2.floor_mib"), "8192\n").unwrap();
        fs::write(p.join("tp4.max_prompt_tokens"), "-5\n").unwrap();
        assert_eq!(read_width_max_prompt_tokens(p, 2), Ok(Some(2048)));
        assert_eq!(read_width_floor_mib(p, 2), Ok(Some(8192)));
        assert_eq!(read_tp4_max_prompt_tokens(p), Ok(Some(0)));
        fs::write(p.join("tp2.max_prompt_tokens"), "lots\n").unwrap();
        assert!(read_width_max_prompt_tokens(p, 2).unwrap_err().contains("invalid tp2.max_prompt_tokens"));
    }

    #[tokio::test]
    async fn window_prober_worker_follows_and_borrowed_window_cache() {
        let dir = TempDir::new().unwrap();
        let p = dir.path();

        let leader_hits = Arc::new(AtomicUsize::new(0));
        let (leader_port, leader_task) =
            spawn_metrics_server(200, r#"{"role":"leader"}"#, Arc::clone(&leader_hits)).await;

        let win_hits = Arc::new(AtomicUsize::new(0));
        let (win_port, win_task) =
            spawn_metrics_server(200, r#"{"window":"studio2"}"#, Arc::clone(&win_hits)).await;

        let leader_win_hits = Arc::new(AtomicUsize::new(0));
        let (leader_win_port, leader_win_task) =
            spawn_metrics_server(200, r#"{"window":"studio1"}"#, Arc::clone(&leader_win_hits)).await;

        let mut members = BTreeMap::new();
        members.insert(
            "S1".to_string(),
            vec!["studio1".to_string(), "studio2".to_string()],
        );
        let mut node_addrs = BTreeMap::new();
        node_addrs.insert("studio1".to_string(), "127.0.0.1".to_string());
        node_addrs.insert("studio2".to_string(), "127.0.0.1".to_string());

        let prober = WindowProber::new(
            p.to_path_buf(),
            members,
            node_addrs,
            vec![win_port, leader_win_port],
            vec![make_backend(
                "S1",
                &format!("http://127.0.0.1:{leader_port}"),
                "studio1",
            )],
            None,
        );

        // Non-borrowed worker -> 404 follows leader.
        let (st, body, _) = prober.resolve_node_metrics("studio2").await;
        assert_eq!(st, 404);
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v, json!({"error": "worker", "node": "studio2", "follows": "studio1"}));

        // Non-borrowed leader -> 200 from backend.
        let (st, body, content_type) = prober.resolve_node_metrics("studio1").await;
        assert_eq!(st, 200);
        assert_eq!(content_type, "application/json; charset=utf-8");
        assert_eq!(String::from_utf8_lossy(&body), r#"{"role":"leader"}"#);
        assert_eq!(leader_hits.load(Ordering::SeqCst), 1);

        // Unknown node -> 404 unknown node.
        let (st, body, _) = prober.resolve_node_metrics("studio9").await;
        assert_eq!(st, 404);
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["error"], "unknown node");

        // Borrowed group -> probes window_ports and caches 5s.
        fs::write(p.join("borrow.S1"), "phase=running\n").unwrap();
        let (st, body, _) = prober.resolve_node_metrics("studio2").await;
        assert_eq!(st, 200);
        assert_eq!(String::from_utf8_lossy(&body), r#"{"window":"studio2"}"#);
        let (st2, _, _) = prober.resolve_node_metrics("studio2").await;
        assert_eq!(st2, 200);
        assert_eq!(win_hits.load(Ordering::SeqCst), 1);

        // Borrowed worker with no window server on itself, but leader has one -> 404 follows.
        let prober2 = WindowProber::new(
            p.to_path_buf(),
            BTreeMap::from([(
                "S1".to_string(),
                vec!["studio1".to_string(), "studio2".to_string()],
            )]),
            BTreeMap::from([("studio1".to_string(), "127.0.0.1".to_string())]),
            vec![leader_win_port],
            vec![],
            None,
        );
        let (st, body, _) = prober2.resolve_node_metrics("studio2").await;
        assert_eq!(st, 404);
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v, json!({"error": "worker", "node": "studio2", "follows": "studio1"}));

        // Borrowed node with no window server anywhere -> 503 borrowed.
        let (st, body, _) = prober2.resolve_node_metrics("studio1").await;
        // studio1 has leader_win_port so it hits 200; test studio3 in S2 with no addr:
        assert_eq!(st, 200);
        let _ = body;
        let prober3 = WindowProber::new(
            p.to_path_buf(),
            BTreeMap::from([("S1".to_string(), vec!["studio1".to_string()])]),
            BTreeMap::new(),
            vec![win_port],
            vec![],
            None,
        );
        let (st, body, _) = prober3.resolve_node_metrics("studio1").await;
        assert_eq!(st, 503);
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v, json!({"error": "borrowed", "node": "studio1"}));

        leader_task.abort();
        win_task.abort();
        leader_win_task.abort();
    }

    #[test]
    fn read_borrow_with_id_extracts_ui_lease_owner() {
        let dir = tempfile::TempDir::new().unwrap();
        let rel = dir.path().join(".ui-lease-studio4-abc.release");
        let cmd = format!("/bin/sh -c '...' ui-lease:sam-eval {} 9999999999", rel.display());
        fs::write(
            dir.path().join("borrow.studio4"),
            format!("holder=42\nphase=stopped\ngroups=S4\nboxes=studio4\ncmd={cmd}\n"),
        )
        .unwrap();
        let (id, info) = read_borrow_with_id(dir.path(), "S4").expect("borrow entry");
        assert_eq!(id, "studio4");
        assert_eq!(info.lessee.as_deref(), Some("sam-eval"));
    }
}
