//! Atomic persistence for the router sticky conversation table and key metadata.

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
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
    /// Table generation last written (or loaded); `None` forces the next save.
    table_saved_generation: Option<u64>,
    meta_saved_generation: Option<u64>,
    /// Bumped by `stop()`; a save thread exits once it no longer matches its own.
    run_epoch: u64,
    thread: Option<JoinHandle<()>>,
}

/// Periodically persists and restores a `Router`'s sticky table and `.meta` file atomically.
pub struct StickyStore {
    router: Arc<Router>,
    path: PathBuf,
    save_interval_s: f64,
    inner: Mutex<StickyStoreInner>,
    io_lock: Mutex<()>,
    condvar: Condvar,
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

        let loaded_entries = read_bounded_file(&self.path, MAX_STICKY_FILE_BYTES)
            .ok()
            .and_then(|raw| serde_json::from_slice::<IndexMap<String, String>>(&raw).ok());
        let Some(entries) = loaded_entries else {
            self.router.replace_sticky_table(IndexMap::new());
            let mut guard = self.inner.lock().expect("sticky store mutex poisoned");
            guard.loaded = 0;
            guard.table_saved_generation = None;
            return;
        };
        let valid: Vec<(String, String)> = entries
            .into_iter()
            .filter(|(_, v)| valid_names.contains(v.as_str()))
            .collect();
        let start = valid.len().saturating_sub(limit);
        let table: IndexMap<String, String> = if limit > 0 {
            valid.into_iter().skip(start).collect()
        } else {
            IndexMap::new()
        };

        let table_generation = self.router.replace_sticky_table(table.clone());
        let mut meta_generation = None;

        if let Some(Ok(meta_obj)) = read_bounded_file(&self.meta_path(), MAX_STICKY_FILE_BYTES)
            .ok()
            .map(|raw| serde_json::from_slice::<IndexMap<String, Value>>(&raw))
        {
            let parsed_meta: IndexMap<String, KeyMeta> = meta_obj
                .into_iter()
                .filter(|(k, _)| table.contains_key(k))
                .filter_map(|(k, v)| {
                    let obj = v.as_object()?;
                    let last = obj.get("last")?.as_f64()?;
                    let tokens = match obj.get("tokens") {
                        None | Some(Value::Null) => None,
                        Some(x) => Some(x.as_u64()?),
                    };
                    let group = obj
                        .get("group")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let sid = obj.get("sid").and_then(Value::as_str).map(str::to_string);
                    Some((
                        k,
                        KeyMeta {
                            last,
                            tokens,
                            group,
                            sid,
                        },
                    ))
                })
                .collect();
            meta_generation = Some(self.router.replace_key_meta(parsed_meta));
        }

        let mut guard = self.inner.lock().expect("sticky store mutex poisoned");
        guard.loaded = table.len();
        guard.table_saved_generation = Some(table_generation);
        guard.meta_saved_generation = meta_generation;
    }

    /// Write `data` to `path` unless `unchanged` says nothing moved; record the outcome.
    fn persist_json<T: Serialize>(
        &self,
        path: &Path,
        data: &T,
        force: bool,
        unchanged: impl FnOnce(&StickyStoreInner) -> bool,
        on_ok: impl FnOnce(&mut StickyStoreInner),
    ) {
        if !force && unchanged(&self.inner.lock().expect("sticky store mutex poisoned")) {
            return;
        }
        let res = crate::util::atomic_write_json(path, data, Some(0o600));
        let mut guard = self.inner.lock().expect("sticky store mutex poisoned");
        match res {
            Ok(()) => on_ok(&mut guard),
            Err(_) => guard.errors += 1,
        }
    }

    /// Atomically persist the sticky table if changed (or if `force` is true).
    pub fn save(&self, force: bool) {
        let _io = crate::util::lock_unpoisoned(&self.io_lock);
        let (generation, data) = self.router.sticky_table_versioned();
        let map: IndexMap<&str, &str> = data.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        self.persist_json(
            &self.path,
            &map,
            force,
            |g| g.table_saved_generation == Some(generation),
            |g| {
                g.table_saved_generation = Some(generation);
                g.saves += 1;
            },
        );
    }

    /// Atomically persist `.meta` if `key_meta_generation` changed (or if `force` is true).
    pub fn save_meta(&self, force: bool) {
        let _io = crate::util::lock_unpoisoned(&self.io_lock);
        let (generation, data) = self.router.key_meta_snapshot();
        self.persist_json(
            &self.meta_path(),
            &data,
            force,
            |g| g.meta_saved_generation == Some(generation),
            |g| g.meta_saved_generation = Some(generation),
        );
    }

    /// Start the periodic background persistence thread.
    pub fn start(self: &Arc<Self>) {
        let mut inner = self.inner.lock().expect("sticky store mutex poisoned");
        if inner.thread.is_some() {
            return;
        }
        let epoch = inner.run_epoch;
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
                while guard.run_epoch == epoch {
                    let (g, _) = me
                        .condvar
                        .wait_timeout(guard, interval)
                        .expect("sticky condvar wait");
                    guard = g;
                    if guard.run_epoch != epoch {
                        break;
                    }
                    drop(guard);
                    me.save(false);
                    me.save_meta(false);
                    guard = me.inner.lock().expect("sticky store mutex poisoned");
                }
            })
            .expect("spawn sticky-save thread");
        inner.thread = Some(handle);
    }

    /// Signal the background thread to stop, join it, and flush table + metadata atomically.
    pub fn stop(&self) {
        let handle = {
            let mut inner = self.inner.lock().expect("sticky store mutex poisoned");
            inner.run_epoch += 1;
            self.condvar.notify_all();
            inner.thread.take()
        };
        if let Some(handle) = handle {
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
    use std::fs;
    use crate::router::test_support::make_spec;

    #[test]
    fn concurrent_start_and_stop_never_hang_or_leave_a_live_thread() {
        let not_a_dir = tempfile::NamedTempFile::new().unwrap();
        let router = Router::builder(vec![make_spec("A", 11301, "s1")]).build();
        // Saves fail before their fsync, so the 300 rounds time only the start/stop race.
        let store = StickyStore::new(router, not_a_dir.path().join("sticky.json"));
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let racing = Arc::clone(&store);
        thread::spawn(move || {
            for _ in 0..300 {
                let gate = Arc::new(std::sync::Barrier::new(2));
                let (other, other_gate) = (Arc::clone(&racing), Arc::clone(&gate));
                let starter = thread::spawn(move || {
                    other_gate.wait();
                    other.start();
                });
                gate.wait();
                racing.stop();
                starter.join().unwrap();
                racing.stop();
            }
            drop(racing);
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("stop() hung joining a thread that start() had re-armed");
        assert_eq!(Arc::strong_count(&store), 1, "a save thread is still alive");
    }

    #[test]
    fn unreadable_table_is_rewritten_but_a_loaded_empty_one_is_not() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("sticky.json");
        let router = Router::builder(vec![make_spec("A", 11301, "s1")]).build();
        let store = StickyStore::new(router, &path);

        fs::write(&path, "{}").unwrap();
        store.load();
        store.save(false);
        assert_eq!(store.stats().saves, 0, "a loaded empty table is already on disk");

        fs::write(&path, "not json").unwrap();
        store.load();
        store.save(false);
        assert_eq!(store.stats().saves, 1);
        assert_eq!(fs::read_to_string(&path).unwrap().trim(), "{}");
    }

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
        let snap = r2.sticky_table_snapshot();
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0], ("k1".to_string(), b1.name.clone()));
        assert_eq!(snap[1], ("k2".to_string(), b2.name.clone()));

        let (_, meta_snap) = r2.key_meta_snapshot();
        assert_eq!(meta_snap.get("k1").and_then(|m| m.tokens), Some(15));

        // Legacy `.meta` entries with `group: null` retain their `last` and `tokens`.
        let meta_path = tmp.path().join("sub").join("sticky.json.meta");
        fs::write(
            &meta_path,
            serde_json::json!({"k1": {"last": 42.0, "tokens": 99, "group": null, "sid": 123}})
                .to_string(),
        )
        .unwrap();
        store2.load();
        let (_, meta_snap2) = r2.key_meta_snapshot();
        let m1 = meta_snap2.get("k1").expect("k1 meta must not be dropped");
        assert_eq!(m1.last, 42.0);
        assert_eq!(m1.tokens, Some(99));
        assert_eq!(m1.group, "");
        assert_eq!(m1.sid, None);

        // Corrupt non-null, non-u64 `tokens` drops the entry.
        fs::write(
            &meta_path,
            serde_json::json!({"k1": {"last": 42.0, "tokens": "bad"}}).to_string(),
        )
        .unwrap();
        store2.load();
        let (_, meta_snap3) = r2.key_meta_snapshot();
        assert!(!meta_snap3.contains_key("k1"));
    }
}
