//! Atomic persistence for the router sticky conversation table and key metadata.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{KeyMeta, Router};

/// Default background save interval in seconds.
pub const STICKY_SAVE_S: f64 = 60.0;
const MAX_STICKY_FILE_BYTES: u64 = 64 * 1024 * 1024;

fn read_bounded_file(path: &Path, max_bytes: u64) -> std::io::Result<Vec<u8>> {
    let f = File::open(path)?;
    let mut buf = Vec::new();
    let n = f.take(max_bytes + 1).read_to_end(&mut buf)?;
    if n as u64 > max_bytes {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "sticky file exceeds size cap",
        ));
    }
    Ok(buf)
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Statistics exposed under `/stats.json["sticky"]`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StickyStats {
    pub path: String,
    pub saves: u64,
    pub errors: u64,
    pub loaded: usize,
}

#[derive(Debug, Default)]
struct StickyStoreInner {
    saves: u64,
    errors: u64,
    loaded: usize,
    last_saved: Option<Vec<(String, String)>>,
    meta_saved_generation: u64,
    stop_requested: bool,
}

fn write_json_atomic<T: Serialize>(path: &Path, data: &T) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("sticky.json");
    let tmp_name = format!("{file_name}.tmp.{pid}.{seq}");
    let tmp_path = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    };

    let serialized = serde_json::to_vec(data)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

    let write_res = (|| -> std::io::Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp_path)?;
        f.write_all(&serialized)?;
        f.flush()?;
        f.sync_all()?;
        Ok(())
    })();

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

/// Periodically persists and restores a `Router`'s sticky table and `.meta` file atomically.
pub struct StickyStore {
    router: Arc<Router>,
    path: PathBuf,
    save_interval_s: f64,
    inner: Mutex<StickyStoreInner>,
    io_lock: Mutex<()>,
    condvar: Condvar,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl StickyStore {
    /// Create a new `StickyStore` with the default 60s save interval.
    pub fn new(router: Arc<Router>, path: impl Into<PathBuf>) -> Arc<Self> {
        Self::with_interval(router, path, STICKY_SAVE_S)
    }

    /// Create a new `StickyStore` with an explicit save interval in seconds.
    pub fn with_interval(
        router: Arc<Router>,
        path: impl Into<PathBuf>,
        save_interval_s: f64,
    ) -> Arc<Self> {
        Arc::new(Self {
            router,
            path: path.into(),
            save_interval_s,
            inner: Mutex::new(StickyStoreInner::default()),
            io_lock: Mutex::new(()),
            condvar: Condvar::new(),
            thread: Mutex::new(None),
        })
    }

    fn meta_path(&self) -> PathBuf {
        let mut s = self.path.as_os_str().to_os_string();
        s.push(".meta");
        PathBuf::from(s)
    }

    /// Load sticky table and optional `.meta` file into the router, filtering unknown backends.
    pub fn load(&self) {
        let valid_names = self.router.backend_names();
        let limit = self.router.sticky_size();

        let loaded_entries = (|| -> Result<IndexMap<String, String>, ()> {
            let raw = read_bounded_file(&self.path, MAX_STICKY_FILE_BYTES).map_err(|_| ())?;
            let val: Value = serde_json::from_slice(&raw).map_err(|_| ())?;
            let obj = val.as_object().ok_or(())?;
            let mut entries = Vec::with_capacity(obj.len());
            for (k, v) in obj {
                let s = v.as_str().ok_or(())?;
                if valid_names.contains(s) {
                    entries.push((k.clone(), s.to_string()));
                }
            }
            let mut table = IndexMap::new();
            if limit > 0 {
                let start = entries.len().saturating_sub(limit);
                for (k, v) in entries.into_iter().skip(start) {
                    table.insert(k, v);
                }
            }
            Ok(table)
        })();

        let table = match loaded_entries {
            Ok(t) => t,
            Err(()) => {
                self.router.replace_sticky_table(IndexMap::new());
                let mut guard = self.inner.lock().expect("sticky store mutex poisoned");
                guard.loaded = 0;
                guard.last_saved = Some(Vec::new());
                return;
            }
        };

        self.router.replace_sticky_table(table.clone());

        if let Ok(meta_raw) = read_bounded_file(&self.meta_path(), MAX_STICKY_FILE_BYTES) {
            if let Ok(Value::Object(meta_obj)) = serde_json::from_slice::<Value>(&meta_raw) {
                let mut parsed_meta: IndexMap<String, KeyMeta> = IndexMap::new();
                for (k, v) in meta_obj {
                    if !table.contains_key(&k) {
                        continue;
                    }
                    let Some(obj) = v.as_object() else {
                        continue;
                    };
                    let Some(last) = obj.get("last").and_then(|x| x.as_f64()) else {
                        continue;
                    };
                    let tokens = match obj.get("tokens") {
                        None | Some(Value::Null) => None,
                        Some(x) => match x.as_u64() {
                            Some(n) => Some(n),
                            None => continue,
                        },
                    };
                    let group = obj
                        .get("group")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_string();
                    let sid = obj.get("sid").and_then(|x| x.as_str()).map(String::from);
                    parsed_meta.insert(
                        k,
                        KeyMeta {
                            last,
                            tokens,
                            group,
                            sid,
                        },
                    );
                }
                self.router.replace_key_meta(parsed_meta);
                let mut guard = self.inner.lock().expect("sticky store mutex poisoned");
                guard.meta_saved_generation = 0;
            }
        }

        let snap: Vec<(String, String)> = table.into_iter().collect();
        let mut guard = self.inner.lock().expect("sticky store mutex poisoned");
        guard.loaded = snap.len();
        guard.last_saved = Some(snap);
    }

    /// Snapshot current LRU sticky table as ordered `(key, backend_name)` pairs.
    pub fn snapshot(&self) -> Vec<(String, String)> {
        self.router.sticky_table_snapshot()
    }

    /// Atomically persist the sticky table if changed (or if `force` is true).
    pub fn save(&self, force: bool) {
        let _io = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let data = self.snapshot();
        {
            let guard = self.inner.lock().expect("sticky store mutex poisoned");
            if !force && guard.last_saved.as_ref() == Some(&data) {
                return;
            }
        }

        let map: IndexMap<String, String> = data.iter().cloned().collect();
        match write_json_atomic(&self.path, &map) {
            Ok(()) => {
                let mut guard = self.inner.lock().expect("sticky store mutex poisoned");
                guard.last_saved = Some(data);
                guard.saves += 1;
            }
            Err(_) => {
                let mut guard = self.inner.lock().expect("sticky store mutex poisoned");
                guard.errors += 1;
            }
        }
    }

    /// Atomically persist `.meta` if `key_meta_generation` changed (or if `force` is true).
    pub fn save_meta(&self, force: bool) {
        let _io = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let (generation, data) = self.router.key_meta_snapshot();
        {
            let guard = self.inner.lock().expect("sticky store mutex poisoned");
            if !force && generation == guard.meta_saved_generation {
                return;
            }
        }

        match write_json_atomic(&self.meta_path(), &data) {
            Ok(()) => {
                let mut guard = self.inner.lock().expect("sticky store mutex poisoned");
                guard.meta_saved_generation = generation;
            }
            Err(_) => {
                let mut guard = self.inner.lock().expect("sticky store mutex poisoned");
                guard.errors += 1;
            }
        }
    }

    /// Start the periodic background persistence thread.
    pub fn start(self: &Arc<Self>) {
        let mut th_guard = self.thread.lock().expect("sticky thread mutex poisoned");
        if th_guard.is_some() {
            return;
        }
        {
            let mut inner = self.inner.lock().expect("sticky store mutex poisoned");
            inner.stop_requested = false;
        }
        let me = Arc::clone(self);
        let interval = crate::util::safe_duration_secs(
            self.save_interval_s,
            0.05,
            crate::util::MAX_SAFE_DURATION_SECS,
        );
        let handle = thread::Builder::new()
            .name("sticky-save".into())
            .spawn(move || {
                let mut guard = me.inner.lock().expect("sticky store mutex poisoned");
                while !guard.stop_requested {
                    let (g, _) = me
                        .condvar
                        .wait_timeout(guard, interval)
                        .expect("sticky condvar wait");
                    guard = g;
                    if guard.stop_requested {
                        break;
                    }
                    drop(guard);
                    me.save(false);
                    me.save_meta(false);
                    guard = me.inner.lock().expect("sticky store mutex poisoned");
                }
            })
            .expect("spawn sticky-save thread");
        *th_guard = Some(handle);
    }

    /// Signal the background thread to stop, join it, and flush table + metadata atomically.
    pub fn stop(&self) {
        {
            let mut inner = self.inner.lock().expect("sticky store mutex poisoned");
            inner.stop_requested = true;
            self.condvar.notify_all();
        }
        if let Some(handle) = self.thread.lock().expect("sticky thread mutex poisoned").take() {
            let _ = handle.join();
        }
        self.save(true);
        self.save_meta(true);
    }

    /// Current persistence stats for `/stats.json["sticky"]`.
    pub fn stats(&self) -> StickyStats {
        let guard = self.inner.lock().expect("sticky store mutex poisoned");
        StickyStats {
            path: self.path.to_string_lossy().into_owned(),
            saves: guard.saves,
            errors: guard.errors,
            loaded: guard.loaded,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::router::test_support::make_spec;

    #[test]
    fn test_sticky_store_roundtrip_lru_and_atomic() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("sub").join("sticky.json");

        let specs = vec![make_spec("A", 11301, "s1"), make_spec("B", 11302, "s2")];
        let r1 = Router::builder(specs.clone()).sticky_size(2).build();

        let (b1, _) = r1.pick_route(Some("k1"), &Default::default(), false, None, &[]);
        let b1 = b1.unwrap();
        r1.done(&b1.name);
        let (b2, _) = r1.pick_route(Some("k2"), &Default::default(), false, None, &[]);
        let b2 = b2.unwrap();
        r1.done(&b2.name);

        let usage = serde_json::json!({"prompt_tokens": 10, "completion_tokens": 5});
        r1.record_key_usage("k1", &b1.name, Some(&usage));

        let store1 = StickyStore::with_interval(Arc::clone(&r1), &path, 0.2);
        store1.start();
        store1.stop();

        assert!(path.exists());
        assert!(store1.stats().saves >= 1);
        assert_eq!(store1.stats().errors, 0);

        // Inject a stale backend name and check filtering + order preservation on reload.
        let raw = fs::read_to_string(&path).unwrap();
        let mut obj: IndexMap<String, String> = serde_json::from_str(&raw).unwrap();
        obj.insert("k_dead".to_string(), "DEAD".to_string());
        fs::write(&path, serde_json::to_string(&obj).unwrap()).unwrap();

        let r2 = Router::builder(specs).sticky_size(2).build();
        let store2 = StickyStore::new(Arc::clone(&r2), &path);
        store2.load();

        assert_eq!(store2.stats().loaded, 2);
        let snap = store2.snapshot();
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0], ("k1".to_string(), b1.name.clone()));
        assert_eq!(snap[1], ("k2".to_string(), b2.name.clone()));

        let (_, meta_snap) = r2.key_meta_snapshot();
        assert_eq!(meta_snap.get("k1").and_then(|m| m.tokens), Some(15));
    }
}
