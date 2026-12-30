//! Provider-grade client API key store: allocation, constant-time authentication,
//! fine-grained rights (`inference`, `dashboard`, optional model allowlist),
//! soft revocation, atomic `0600` persistence, and lazy mtime-gated reload.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use http::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::feed::auth::{check_api_key, extract_offered_keys};
use crate::types::unix_now_s;
use crate::util::{emit_structured_log, is_loopback_ip, lock_unpoisoned};

const STORE_VERSION: u32 = 1;
const RELOAD_INTERVAL: Duration = Duration::from_secs(2);
const SECRET_PREFIX: &str = "mlxr_";
const MAX_KEYS: usize = 256;

/// Rights granted to a non-superuser client key.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct KeyRights {
    #[serde(default = "default_true")]
    pub inference: bool,
    #[serde(default)]
    pub dashboard: bool,
    /// Optional model allowlist. Empty means all models are permitted.
    #[serde(default)]
    pub models: Vec<String>,
}

fn default_true() -> bool {
    true
}

impl Default for KeyRights {
    fn default() -> Self {
        Self {
            inference: true,
            dashboard: false,
            models: Vec::new(),
        }
    }
}

impl KeyRights {
    pub fn normalized(mut self) -> Self {
        self.models = self
            .models
            .into_iter()
            .map(|m| m.trim().to_string())
            .filter(|m| !m.is_empty())
            .collect();
        self.models.sort();
        self.models.dedup();
        self
    }

    /// True when this key may access `model` (empty allowlist admits any model).
    pub fn allows_model(&self, model: Option<&str>) -> bool {
        if self.models.is_empty() {
            return true;
        }
        let Some(m) = model.map(str::trim).filter(|s| !s.is_empty()) else {
            return false;
        };
        self.models.iter().any(|allowed| allowed.eq_ignore_ascii_case(m))
    }
}

/// Public identity attached to an authenticated non-su client request.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ClientKeyIdentity {
    pub id: String,
    pub name: String,
    pub prefix: String,
    pub rights: KeyRights,
}

/// Resolved caller privilege level for any HTTP request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthPrincipal {
    /// Neither a router key nor a client-key store is configured (open dev mode).
    Open,
    /// Loopback caller or caller presenting the router superuser API key.
    Superuser,
    /// Authenticated non-su client key with explicit rights.
    Client(ClientKeyIdentity),
    /// Remote caller with missing, invalid, or revoked credentials.
    Denied,
}

impl AuthPrincipal {
    pub fn is_superuser(&self) -> bool {
        matches!(self, Self::Open | Self::Superuser)
    }

    pub fn can_inference(&self) -> bool {
        match self {
            Self::Open | Self::Superuser => true,
            Self::Client(id) => id.rights.inference,
            Self::Denied => false,
        }
    }

    pub fn can_dashboard(&self) -> bool {
        match self {
            Self::Open | Self::Superuser => true,
            Self::Client(id) => id.rights.dashboard,
            Self::Denied => false,
        }
    }

    pub fn client_identity(&self) -> Option<&ClientKeyIdentity> {
        match self {
            Self::Client(id) => Some(id),
            _ => None,
        }
    }

    /// Whether the caller presented a credential that failed auth (`401`) vs authenticated
    /// without the required privilege (`403`).
    pub fn is_denied(&self) -> bool {
        matches!(self, Self::Denied)
    }
}

/// One persisted record inside `client-keys.json`. Plaintext secrets are never stored.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredClientKey {
    pub id: String,
    pub name: String,
    pub prefix: String,
    pub hash: String,
    #[serde(default)]
    pub rights: KeyRights,
    pub created_at: f64,
    #[serde(default)]
    pub revoked_at: Option<f64>,
    #[serde(default)]
    pub last_used_at: Option<f64>,
}

impl StoredClientKey {
    pub fn is_active(&self) -> bool {
        self.revoked_at.is_none()
    }

    pub fn to_public_json(&self) -> Value {
        json!({
            "id": self.id,
            "name": self.name,
            "prefix": self.prefix,
            "rights": self.rights,
            "created_at": self.created_at,
            "revoked_at": self.revoked_at,
            "last_used_at": self.last_used_at,
            "active": self.is_active(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KeyFileDoc {
    #[serde(default = "default_version")]
    version: u32,
    #[serde(default)]
    keys: Vec<StoredClientKey>,
}

fn default_version() -> u32 {
    STORE_VERSION
}

struct CachedKey {
    record: StoredClientKey,
    digest: [u8; 32],
}

struct StoreInner {
    checked_at: Instant,
    stamp: Option<(Option<SystemTime>, u64)>,
    reload_interval: Duration,
    keys: Vec<CachedKey>,
}

/// Thread-safe client key store with constant-time verification and atomic `0600` persistence.
pub struct ClientKeyStore {
    path: Option<PathBuf>,
    inner: Mutex<StoreInner>,
}

impl std::fmt::Debug for ClientKeyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = lock_unpoisoned(&self.inner).keys.len();
        f.debug_struct("ClientKeyStore")
            .field("path", &self.path)
            .field("count", &count)
            .finish()
    }
}

fn os_random_bytes(out: &mut [u8]) -> Result<(), String> {
    let mut f = File::open("/dev/urandom")
        .map_err(|e| format!("cannot open /dev/urandom for key generation: {e}"))?;
    f.read_exact(out)
        .map_err(|e| format!("cannot read random bytes for key generation: {e}"))
}

fn sha256_bytes(s: &str) -> [u8; 32] {
    let digest = Sha256::digest(s.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

fn validate_key_name(raw: &str) -> Result<String, String> {
    let name = raw.trim();
    if name.is_empty() {
        return Err("key name must be a non-empty string".to_string());
    }
    if name.chars().count() > 64 {
        return Err("key name must be at most 64 characters".to_string());
    }
    if name.chars().any(char::is_control) {
        return Err("key name must not contain control characters".to_string());
    }
    Ok(name.to_string())
}

fn decode_hash_hex(hex_str: &str) -> Result<[u8; 32], String> {
    let bytes = hex::decode(hex_str.trim())
        .map_err(|e| format!("invalid sha256 hash hex: {e}"))?;
    if bytes.len() != 32 {
        return Err(format!("expected 32-byte sha256 hash, got {} bytes", bytes.len()));
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    Ok(out)
}

fn parse_key_file(raw: &str) -> Result<Vec<CachedKey>, String> {
    let doc: KeyFileDoc =
        serde_json::from_str(raw).map_err(|e| format!("invalid client_keys_file JSON: {e}"))?;
    if doc.version != STORE_VERSION {
        return Err(format!(
            "unsupported client_keys_file version {} (expected {})",
            doc.version, STORE_VERSION
        ));
    }
    let mut out = Vec::with_capacity(doc.keys.len());
    let mut seen_ids = std::collections::HashSet::with_capacity(doc.keys.len());
    for mut rec in doc.keys {
        rec.name = validate_key_name(&rec.name)?;
        rec.id = rec.id.trim().to_string();
        if rec.id.is_empty() || !seen_ids.insert(rec.id.clone()) {
            return Err(format!("invalid or duplicate client key id {:?}", rec.id));
        }
        rec.rights = rec.rights.normalized();
        let digest = decode_hash_hex(&rec.hash)?;
        out.push(CachedKey { record: rec, digest });
    }
    Ok(out)
}

fn file_stamp(path: &Path) -> Result<(Option<SystemTime>, u64), std::io::Error> {
    let meta = fs::metadata(path)?;
    Ok((meta.modified().ok(), meta.len()))
}

fn write_atomic_0600(path: &Path, keys: &[CachedKey]) -> Result<(Option<SystemTime>, u64), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .map_err(|e| format!("cannot create dir {}: {e}", parent.display()))?;
        }
    }
    let doc = KeyFileDoc {
        version: STORE_VERSION,
        keys: keys.iter().map(|k| k.record.clone()).collect(),
    };
    let mut payload =
        serde_json::to_vec_pretty(&doc).map_err(|e| format!("serialize keys failed: {e}"))?;
    payload.push(b'\n');

    let mut rand_suffix = [0u8; 6];
    let _ = os_random_bytes(&mut rand_suffix);
    let tmp_name = format!(
        ".{}.tmp.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("client-keys.json"),
        hex::encode(rand_suffix)
    );
    let tmp_path = path.with_file_name(tmp_name);

    let mut opts = OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let write_res = opts
        .open(&tmp_path)
        .and_then(|mut f| {
            f.write_all(&payload)?;
            f.sync_all()
        });
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("cannot write {}: {err}", tmp_path.display()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
    }
    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("cannot rename {} -> {}: {err}", tmp_path.display(), path.display()));
    }
    file_stamp(path).map_err(|e| format!("cannot stat {}: {e}", path.display()))
}

impl ClientKeyStore {
    /// Load (or initialize empty when missing) from `path`. Fails fast if the file exists and is
    /// unreadable or malformed JSON.
    pub fn from_file(path: PathBuf) -> Result<Self, String> {
        let (keys, stamp) = match fs::read_to_string(&path) {
            Ok(raw) => {
                let parsed = parse_key_file(&raw)?;
                let st = file_stamp(&path).ok();
                (parsed, st)
            }
            Err(e) if e.kind() == ErrorKind::NotFound => (Vec::new(), None),
            Err(e) => {
                return Err(format!(
                    "cannot read client_keys_file {}: {e}",
                    path.display()
                ))
            }
        };
        Ok(Self {
            path: Some(path),
            inner: Mutex::new(StoreInner {
                checked_at: Instant::now(),
                stamp,
                reload_interval: RELOAD_INTERVAL,
                keys,
            }),
        })
    }

    /// In-memory store for tests. Each tuple is `(id, name, secret, rights)`.
    pub fn from_static(entries: Vec<(&str, &str, &str, KeyRights)>) -> Self {
        let now = unix_now_s();
        let keys = entries
            .into_iter()
            .map(|(id, name, secret, rights)| {
                let digest = sha256_bytes(secret);
                let prefix = format!(
                    "{}…",
                    secret.chars().take(10).collect::<String>()
                );
                CachedKey {
                    record: StoredClientKey {
                        id: id.to_string(),
                        name: name.to_string(),
                        prefix,
                        hash: hex::encode(digest),
                        rights: rights.normalized(),
                        created_at: now,
                        revoked_at: None,
                        last_used_at: None,
                    },
                    digest,
                }
            })
            .collect();
        Self {
            path: None,
            inner: Mutex::new(StoreInner {
                checked_at: Instant::now(),
                stamp: None,
                reload_interval: RELOAD_INTERVAL,
                keys,
            }),
        }
    }

    #[cfg(test)]
    pub fn with_reload_interval(self, interval: Duration) -> Self {
        lock_unpoisoned(&self.inner).reload_interval = interval;
        self
    }

    fn maybe_reload_locked(&self, inner: &mut StoreInner, force: bool) {
        let Some(ref path) = self.path else {
            return;
        };
        if !force && inner.checked_at.elapsed() < inner.reload_interval {
            return;
        }
        inner.checked_at = Instant::now();
        match file_stamp(path) {
            Ok(stamp) => {
                if inner.stamp == Some(stamp) {
                    return;
                }
                match fs::read_to_string(path).and_then(|raw| {
                    parse_key_file(&raw).map_err(|e| std::io::Error::new(ErrorKind::InvalidData, e))
                }) {
                    Ok(keys) => {
                        inner.keys = keys;
                        inner.stamp = Some(stamp);
                    }
                    Err(err) => {
                        // Fail closed so a corrupted edit never keeps revoked keys live.
                        inner.keys.clear();
                        inner.stamp = None;
                        emit_structured_log(&json!({
                            "ts": unix_now_s(),
                            "event": "client_keys_reload_failed",
                            "path": path.to_string_lossy(),
                            "error": err.to_string(),
                        }));
                    }
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                if inner.stamp.is_some() || !inner.keys.is_empty() {
                    inner.keys.clear();
                    inner.stamp = None;
                }
            }
            Err(err) => {
                inner.keys.clear();
                inner.stamp = None;
                emit_structured_log(&json!({
                    "ts": unix_now_s(),
                    "event": "client_keys_reload_failed",
                    "path": path.to_string_lossy(),
                    "error": err.to_string(),
                }));
            }
        }
    }

    /// Constant-time lookup across all active keys. Updates `last_used_at` in memory on hit.
    pub fn authenticate(&self, offered: Option<&str>) -> Option<ClientKeyIdentity> {
        let offered = offered.map(str::trim).filter(|s| !s.is_empty())?;
        let digest = sha256_bytes(offered);
        let mut inner = lock_unpoisoned(&self.inner);
        self.maybe_reload_locked(&mut inner, false);

        let mut matched_idx: Option<usize> = None;
        for (idx, entry) in inner.keys.iter().enumerate() {
            let eq = bool::from(digest.ct_eq(&entry.digest));
            if eq && entry.record.is_active() && matched_idx.is_none() {
                matched_idx = Some(idx);
            }
        }
        let idx = matched_idx?;
        let now = unix_now_s();
        inner.keys[idx].record.last_used_at = Some(now);
        let rec = &inner.keys[idx].record;
        Some(ClientKeyIdentity {
            id: rec.id.clone(),
            name: rec.name.clone(),
            prefix: rec.prefix.clone(),
            rights: rec.rights.clone(),
        })
    }

    /// Return public metadata for all keys (newest first). Never includes hashes or secrets.
    pub fn list(&self) -> Vec<StoredClientKey> {
        let mut inner = lock_unpoisoned(&self.inner);
        self.maybe_reload_locked(&mut inner, true);
        let mut out: Vec<StoredClientKey> = inner.keys.iter().map(|k| k.record.clone()).collect();
        out.sort_by(|a, b| {
            b.created_at
                .partial_cmp(&a.created_at)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        out
    }

    /// Lookup display name by key id (used for usage attribution tables).
    pub fn name_map(&self) -> std::collections::HashMap<String, StoredClientKey> {
        let mut inner = lock_unpoisoned(&self.inner);
        self.maybe_reload_locked(&mut inner, false);
        inner
            .keys
            .iter()
            .map(|k| (k.record.id.clone(), k.record.clone()))
            .collect()
    }

    /// Allocate a new key, persist atomically, and return `(metadata, one_time_plaintext_secret)`.
    pub fn allocate(
        &self,
        raw_name: &str,
        rights: KeyRights,
    ) -> Result<(StoredClientKey, String), String> {
        let name = validate_key_name(raw_name)?;
        let rights = rights.normalized();

        let mut id_bytes = [0u8; 6];
        let mut secret_bytes = [0u8; 32];
        os_random_bytes(&mut id_bytes)?;
        os_random_bytes(&mut secret_bytes)?;

        let id = format!("k_{}", hex::encode(id_bytes));
        let secret = format!("{SECRET_PREFIX}{}", hex::encode(secret_bytes));
        let prefix = format!("{}…", &secret[..13]);
        let digest = sha256_bytes(&secret);
        let rec = StoredClientKey {
            id,
            name,
            prefix,
            hash: hex::encode(digest),
            rights,
            created_at: unix_now_s(),
            revoked_at: None,
            last_used_at: None,
        };

        let mut inner = lock_unpoisoned(&self.inner);
        self.maybe_reload_locked(&mut inner, true);
        if inner.keys.len() >= MAX_KEYS {
            return Err(format!("key limit reached ({MAX_KEYS})"));
        }
        inner.keys.push(CachedKey {
            record: rec.clone(),
            digest,
        });
        if let Some(ref path) = self.path {
            match write_atomic_0600(path, &inner.keys) {
                Ok(stamp) => {
                    inner.stamp = Some(stamp);
                    inner.checked_at = Instant::now();
                }
                Err(err) => {
                    inner.keys.pop();
                    return Err(err);
                }
            }
        }
        Ok((rec, secret))
    }

    /// Update name and/or rights of an existing key.
    pub fn update(
        &self,
        id: &str,
        new_name: Option<&str>,
        new_rights: Option<KeyRights>,
    ) -> Result<StoredClientKey, (u16, String)> {
        let validated_name = match new_name {
            Some(n) => Some(validate_key_name(n).map_err(|e| (400, e))?),
            None => None,
        };
        let mut inner = lock_unpoisoned(&self.inner);
        self.maybe_reload_locked(&mut inner, true);
        let Some(idx) = inner.keys.iter().position(|k| k.record.id == id) else {
            return Err((404, format!("unknown key {id:?}")));
        };
        let prev = inner.keys[idx].record.clone();
        if let Some(name) = validated_name {
            inner.keys[idx].record.name = name;
        }
        if let Some(rights) = new_rights {
            inner.keys[idx].record.rights = rights.normalized();
        }
        let updated = inner.keys[idx].record.clone();
        if let Some(ref path) = self.path {
            match write_atomic_0600(path, &inner.keys) {
                Ok(stamp) => {
                    inner.stamp = Some(stamp);
                    inner.checked_at = Instant::now();
                }
                Err(err) => {
                    inner.keys[idx].record = prev;
                    return Err((500, err));
                }
            }
        }
        Ok(updated)
    }

    /// Soft-revoke a key immediately while preserving its record for historical usage attribution.
    pub fn revoke(&self, id: &str) -> Result<StoredClientKey, (u16, String)> {
        let mut inner = lock_unpoisoned(&self.inner);
        self.maybe_reload_locked(&mut inner, true);
        let Some(idx) = inner.keys.iter().position(|k| k.record.id == id) else {
            return Err((404, format!("unknown key {id:?}")));
        };
        let prev_revoked = inner.keys[idx].record.revoked_at;
        if inner.keys[idx].record.revoked_at.is_none() {
            inner.keys[idx].record.revoked_at = Some(unix_now_s());
        }
        let updated = inner.keys[idx].record.clone();
        if let Some(ref path) = self.path {
            match write_atomic_0600(path, &inner.keys) {
                Ok(stamp) => {
                    inner.stamp = Some(stamp);
                    inner.checked_at = Instant::now();
                }
                Err(err) => {
                    inner.keys[idx].record.revoked_at = prev_revoked;
                    return Err((500, err));
                }
            }
        }
        Ok(updated)
    }

    /// Permanently delete a key record.
    pub fn delete(&self, id: &str) -> Result<StoredClientKey, (u16, String)> {
        let mut inner = lock_unpoisoned(&self.inner);
        self.maybe_reload_locked(&mut inner, true);
        let Some(idx) = inner.keys.iter().position(|k| k.record.id == id) else {
            return Err((404, format!("unknown key {id:?}")));
        };
        let removed = inner.keys.remove(idx);
        if let Some(ref path) = self.path {
            match write_atomic_0600(path, &inner.keys) {
                Ok(stamp) => {
                    inner.stamp = Some(stamp);
                    inner.checked_at = Instant::now();
                }
                Err(err) => {
                    inner.keys.insert(idx, removed);
                    return Err((500, err));
                }
            }
        }
        Ok(removed.record)
    }
}

/// Resolve the caller's principal for any request.
///
/// Order of precedence:
/// 1. Explicit master/router key -> `Superuser`
/// 2. Explicit active client key -> `Client(identity)` (checked BEFORE loopback so testing a
///    client key from localhost exercises its exact scoped rights & upstream key swap!)
/// 3. Loopback caller -> `Superuser`
/// 4. Neither router key nor client-key store configured -> `Open`
/// 5. Otherwise -> `Denied`
pub fn authenticate_request(
    client_ip: IpAddr,
    headers: &HeaderMap,
    router_key: Option<&str>,
    client_keys: Option<&ClientKeyStore>,
) -> AuthPrincipal {
    let (bearer, x_api_key) = extract_offered_keys(headers);
    let expected_router = router_key.filter(|k| !k.is_empty());

    if expected_router.is_some()
        && (check_api_key(bearer, expected_router) || check_api_key(x_api_key, expected_router))
    {
        return AuthPrincipal::Superuser;
    }

    if let Some(store) = client_keys {
        if let Some(id) = store
            .authenticate(bearer)
            .or_else(|| store.authenticate(x_api_key))
        {
            return AuthPrincipal::Client(id);
        }
    }

    if is_loopback_ip(client_ip) {
        return AuthPrincipal::Superuser;
    }

    if expected_router.is_none() && client_keys.is_none() {
        return AuthPrincipal::Open;
    }

    AuthPrincipal::Denied
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::header::{HeaderName, HeaderValue};
    use tempfile::TempDir;

    fn hdrs(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (k, v) in pairs {
            map.insert(
                HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        map
    }

    #[test]
    fn allocate_authenticate_update_revoke_delete_persists_without_plaintext() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("client-keys.json");
        let store = ClientKeyStore::from_file(path.clone()).unwrap();
        assert!(store.list().is_empty());

        let (rec, secret) = store
            .allocate(
                "alex",
                KeyRights {
                    inference: true,
                    dashboard: false,
                    models: vec![" Qwen4 ".into(), "".into()],
                },
            )
            .unwrap();
        assert!(secret.starts_with(SECRET_PREFIX));
        assert!(secret.len() > 60);
        assert_eq!(rec.name, "alex");
        assert_eq!(rec.rights.models, vec!["Qwen4"]);

        // Disk file must never contain plaintext secret and must be 0600 on Unix.
        let disk = fs::read_to_string(&path).unwrap();
        assert!(!disk.contains(&secret), "plaintext secret leaked to disk!");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Reload from disk into a fresh store and authenticate.
        let reloaded = ClientKeyStore::from_file(path.clone()).unwrap();
        let id = reloaded.authenticate(Some(&secret)).expect("should auth");
        assert_eq!(id.id, rec.id);
        assert_eq!(id.name, "alex");
        assert!(id.rights.inference);
        assert!(!id.rights.dashboard);
        assert!(id.rights.allows_model(Some("qwen4")));
        assert!(!id.rights.allows_model(Some("deepseek")));
        assert!(!id.rights.allows_model(None));

        // Update rights to enable dashboard and lift model restriction.
        let updated = reloaded
            .update(
                &rec.id,
                Some("alex-v2"),
                Some(KeyRights {
                    inference: true,
                    dashboard: true,
                    models: vec![],
                }),
            )
            .unwrap();
        assert_eq!(updated.name, "alex-v2");
        assert!(updated.rights.dashboard);
        assert!(updated.rights.allows_model(Some("anything")));

        // Revoke immediately blocks auth while preserving record in list().
        let revoked = reloaded.revoke(&rec.id).unwrap();
        assert!(!revoked.is_active());
        assert!(reloaded.authenticate(Some(&secret)).is_none());
        assert_eq!(reloaded.list().len(), 1);

        // Delete removes permanently.
        reloaded.delete(&rec.id).unwrap();
        assert!(reloaded.list().is_empty());
    }

    #[test]
    fn lazy_reload_fails_closed_on_corrupt_or_deleted_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("client-keys.json");
        let store = ClientKeyStore::from_file(path.clone())
            .unwrap()
            .with_reload_interval(Duration::from_millis(0));
        let (_rec, secret) = store.allocate("friend", KeyRights::default()).unwrap();
        assert!(store.authenticate(Some(&secret)).is_some());

        // Corrupt the file externally -> next auth must fail closed.
        fs::write(&path, "{broken json").unwrap();
        assert!(store.authenticate(Some(&secret)).is_none());

        // Delete the file -> must remain fail-closed.
        fs::remove_file(&path).unwrap();
        assert!(store.authenticate(Some(&secret)).is_none());
    }

    #[test]
    fn authenticate_request_matrix_and_loopback_client_key_precedence() {
        let remote: IpAddr = "192.168.86.83".parse().unwrap();
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let store = ClientKeyStore::from_static(vec![
            (
                "k_inf",
                "friend-inf",
                "mlxr_friend_inf",
                KeyRights {
                    inference: true,
                    dashboard: false,
                    models: vec![],
                },
            ),
            (
                "k_dash",
                "friend-dash",
                "mlxr_friend_dash",
                KeyRights {
                    inference: true,
                    dashboard: true,
                    models: vec![],
                },
            ),
        ]);

        // Unauthenticated remote with router key -> Denied (closes S1 bypass).
        assert_eq!(
            authenticate_request(remote, &HeaderMap::new(), Some("su-key"), Some(&store)),
            AuthPrincipal::Denied
        );
        // Bogus bearer on remote -> Denied.
        assert_eq!(
            authenticate_request(
                remote,
                &hdrs(&[("Authorization", "Bearer bogus")]),
                Some("su-key"),
                Some(&store)
            ),
            AuthPrincipal::Denied
        );
        // Master key -> Superuser.
        assert_eq!(
            authenticate_request(
                remote,
                &hdrs(&[("Authorization", "Bearer su-key")]),
                Some("su-key"),
                Some(&store)
            ),
            AuthPrincipal::Superuser
        );
        // Client key on remote -> Client with exact rights.
        let p = authenticate_request(
            remote,
            &hdrs(&[("Authorization", "Bearer mlxr_friend_inf")]),
            Some("su-key"),
            Some(&store),
        );
        assert!(p.can_inference());
        assert!(!p.can_dashboard());
        assert!(!p.is_superuser());
        assert_eq!(p.client_identity().unwrap().id, "k_inf");

        // Client key on loopback STILL resolves as Client (not Superuser!) so testing locally works.
        let p_lo = authenticate_request(
            loopback,
            &hdrs(&[("x-api-key", "mlxr_friend_dash")]),
            Some("su-key"),
            Some(&store),
        );
        assert_eq!(p_lo.client_identity().unwrap().id, "k_dash");
        assert!(p_lo.can_dashboard());
        assert!(!p_lo.is_superuser());

        // Loopback without key -> Superuser.
        assert_eq!(
            authenticate_request(loopback, &HeaderMap::new(), Some("su-key"), Some(&store)),
            AuthPrincipal::Superuser
        );
        // No auth configured at all -> Open.
        assert_eq!(
            authenticate_request(remote, &HeaderMap::new(), None, None),
            AuthPrincipal::Open
        );
    }
}
