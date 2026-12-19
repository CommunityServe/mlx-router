//! Deterministic E2E routing + Mover torture test enforcing load, lease, and anti-ping-pong invariants.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use http::HeaderMap;
use serde_json::{json, Value};
use tempfile::TempDir;

use mlx_router::cluster::mover::{
    BackendMoverSnapshot, IdleCandidate, MoveTransferExecutor, Mover, MoverHost,
};
use mlx_router::router::Router;
use mlx_router::types::{BackendSpec, ClusterApi, MoverConfig, PeerFetchResult, PromptCredit};

fn now_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

fn spec(name: &str, port: u16, box_name: &str) -> BackendSpec {
    BackendSpec {
        name: name.to_string(),
        url: format!("http://127.0.0.1:{port}"),
        scheme: "http".to_string(),
        host: "127.0.0.1".to_string(),
        port,
        box_name: box_name.to_string(),
        mem_total_gb: None,
        chip: None,
        cpu_cores: None,
        gpu_cores: None,
    }
}

struct TortureState {
    leased: HashSet<String>,
    tp_width: HashMap<String, u32>,
    admits: HashMap<String, bool>,
    homes: HashMap<String, String>,
    real_inflight: HashMap<String, usize>,
    tokens: HashMap<String, u64>,
    last_ts: HashMap<String, f64>,
    moves: Vec<(u64, String, String, String)>,
    route_moves: Vec<(u64, String, String, String)>,
    tick: u64,
}

struct TortureCluster {
    state: Arc<Mutex<TortureState>>,
    mover: Mutex<Option<Arc<Mover>>>,
}

impl ClusterApi for TortureCluster {
    fn is_drained(&self, backend_name: &str) -> bool {
        self.state.lock().unwrap().leased.contains(backend_name)
    }

    fn admits(&self, backend_name: &str) -> bool {
        let st = self.state.lock().unwrap();
        !st.leased.contains(backend_name) && st.admits.get(backend_name).copied().unwrap_or(true)
    }

    fn fetch_enabled(&self) -> bool {
        true
    }

    fn serving_width(&self, backend_name: &str) -> u32 {
        self.state
            .lock()
            .unwrap()
            .tp_width
            .get(backend_name)
            .copied()
            .unwrap_or(1)
    }

    fn note_route_move(&self, key: &str) {
        if let Some(m) = self.mover.lock().unwrap().as_ref() {
            m.note_route_move(key);
        }
    }
}

struct TortureHost {
    layout_dir: std::path::PathBuf,
    router: Arc<Router>,
    state: Arc<Mutex<TortureState>>,
    sids: Mutex<HashMap<String, String>>,
}

impl MoverHost for TortureHost {
    fn layout_dir(&self) -> &std::path::Path {
        &self.layout_dir
    }

    fn fetch_enabled(&self) -> bool {
        true
    }

    fn backends(&self) -> Vec<BackendMoverSnapshot> {
        let inflight = self.router.inflight_snapshot();
        let st = self.state.lock().unwrap();
        let mut counts: HashMap<String, usize> = HashMap::new();
        for home in st.homes.values() {
            *counts.entry(home.clone()).or_insert(0) += 1;
        }
        self.router
            .backend_specs()
            .into_iter()
            .map(|s| {
                let leased = st.leased.contains(&s.name);
                let admits = !leased && st.admits.get(&s.name).copied().unwrap_or(true);
                let tp_width = st.tp_width.get(&s.name).copied().unwrap_or(1);
                let inf = inflight.get(&s.name).copied().unwrap_or(0) as usize;
                let active_sessions = counts.get(&s.name).copied().unwrap_or(0);
                BackendMoverSnapshot {
                    down: false,
                    drained: leased,
                    admits,
                    tp_width,
                    inflight: inf,
                    routed: 0,
                    active_sessions,
                    spec: s,
                }
            })
            .collect()
    }

    fn table_home(&self, key: &str) -> Option<String> {
        self.state.lock().unwrap().homes.get(key).cloned()
    }

    fn export_sid(&self, key: &str) -> Option<String> {
        self.sids.lock().unwrap().get(key).cloned()
    }

    fn session_size(&self, key: &str) -> Option<u64> {
        self.state.lock().unwrap().tokens.get(key).copied()
    }

    fn active_session_keys(&self, backend_name: &str, max_age_s: f64) -> Vec<String> {
        let st = self.state.lock().unwrap();
        let sids = self.sids.lock().unwrap();
        let now = now_s();
        let items: Vec<IdleCandidate> = st
            .homes
            .iter()
            .filter_map(|(k, h)| {
                if h != backend_name || !sids.contains_key(k) {
                    return None;
                }
                let last = st.last_ts.get(k).copied().unwrap_or(now);
                if now - last > max_age_s {
                    return None;
                }
                Some(IdleCandidate {
                    key: k.clone(),
                    tokens: st.tokens.get(k).copied(),
                    last,
                })
            })
            .collect();
        mlx_router::server::order_active_session_keys(items)
    }

    fn idle_candidates(
        &self,
        _backend_name: &str,
        _max_age_s: f64,
        _exclude: &HashSet<String>,
    ) -> Vec<IdleCandidate> {
        Vec::new()
    }

    fn preimport_candidates(
        &self,
        _leader_name: &str,
        _max_age_s: f64,
    ) -> (Vec<(String, IdleCandidate)>, usize) {
        (Vec::new(), 0)
    }

    fn acquire_inflight(&self, backend_name: &str) {
        self.router.acquire_inflight(backend_name);
    }

    fn release_inflight(&self, backend_name: &str) {
        self.router.release_inflight(backend_name);
    }

    fn snapshot_credit(&self, _key: &str, _sid: &str, _src: &str) -> Option<PromptCredit> {
        None
    }

    fn commit_flip(
        &self,
        key: &str,
        src: &str,
        dst: &str,
        _sid: &str,
        _credit: Option<PromptCredit>,
    ) -> bool {
        let mut st = self.state.lock().unwrap();
        if st.homes.get(key).map(String::as_str) != Some(src) {
            return false;
        }
        st.homes.insert(key.to_string(), dst.to_string());
        let tick = st.tick;
        st.moves
            .push((tick, key.to_string(), src.to_string(), dst.to_string()));
        true
    }

    fn auth_headers(&self) -> HeaderMap {
        HeaderMap::new()
    }

    fn log_event(&self, _event: Value) {}
}

type ExecMove = (String, String, String, usize, usize);

struct RecordingExec {
    host: Arc<TortureHost>,
    moves: Mutex<Vec<ExecMove>>,
}

#[async_trait]
impl MoveTransferExecutor for RecordingExec {
    async fn execute_move(
        &self,
        key: &str,
        _sid: &str,
        src: &BackendSpec,
        dst: &BackendSpec,
        _auth_headers: &HeaderMap,
        _timeout: Duration,
    ) -> PeerFetchResult {
        // Measure TRUE real-request inflight (excluding all Mover holds on both src and dst).
        let (src_inf, dst_inf) = {
            let st = self.host.state.lock().unwrap();
            (
                st.real_inflight.get(&src.name).copied().unwrap_or(0),
                st.real_inflight.get(&dst.name).copied().unwrap_or(0),
            )
        };
        self.moves.lock().unwrap().push((
            key.to_string(),
            src.name.clone(),
            dst.name.clone(),
            src_inf,
            dst_inf,
        ));
        PeerFetchResult {
            ok: true,
            transport: "rdma".to_string(),
            stage: Some("import".to_string()),
            outcome: "imported".to_string(),
            message: String::new(),
            bytes: 60_000_000,
            offer_ms: Some(10.0),
            transfer_ms: Some(7.0),
            attach_ms: Some(20.0),
            total_ms: 37.0,
            terminal: false,
            memory_refused: false,
            duplicate: false,
        }
    }
}

struct Lcg(u64);
impl Lcg {
    fn next_usize(&mut self, bound: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) as usize) % bound
    }
}

#[tokio::test]
async fn routing_and_mover_torture_enforces_lease_load_and_no_ping_pong() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("fetch.on"), "").unwrap();

    let specs = vec![
        spec("S1", 11311, "studio1"),
        spec("S2", 11312, "studio2"),
        spec("S3", 11313, "studio3"),
        spec("S4", 11314, "studio4"),
    ];
    let router = Arc::new(Router::builder(specs).build());
    let state = Arc::new(Mutex::new(TortureState {
        leased: HashSet::from(["S1".to_string()]),
        tp_width: HashMap::from([
            ("S1".into(), 1),
            ("S2".into(), 1),
            ("S3".into(), 1),
            ("S4".into(), 1),
        ]),
        admits: HashMap::from([
            ("S1".into(), false),
            ("S2".into(), true),
            ("S3".into(), true),
            ("S4".into(), true),
        ]),
        homes: HashMap::new(),
        real_inflight: HashMap::new(),
        tokens: HashMap::new(),
        last_ts: HashMap::new(),
        moves: Vec::new(),
        route_moves: Vec::new(),
        tick: 0,
    }));
    let cluster = Arc::new(TortureCluster {
        state: Arc::clone(&state),
        mover: Mutex::new(None),
    });
    let host = Arc::new(TortureHost {
        layout_dir: dir.path().to_path_buf(),
        router: Arc::clone(&router),
        state: Arc::clone(&state),
        sids: Mutex::new(HashMap::new()),
    });
    let exec = Arc::new(RecordingExec {
        host: Arc::clone(&host),
        moves: Mutex::new(Vec::new()),
    });
    let mover = Arc::new(Mover::new(
        MoverConfig {
            enabled: true,
            interval_s: 0.05,
            max_concurrent: 2,
        },
        Arc::clone(&host) as Arc<dyn MoverHost>,
        Arc::clone(&exec) as Arc<dyn MoveTransferExecutor>,
    ));
    *cluster.mover.lock().unwrap() = Some(Arc::clone(&mover));

    let coding_msgs = vec![
        json!({"role": "user", "content": "turn 1"}),
        json!({"role": "assistant", "content": "reply 1"}),
        json!({"role": "user", "content": "turn 2"}),
    ];
    let now = now_s();
    for (idx, (key, home, tokens)) in [
        ("c1", "S2", 250_000u64),
        ("c2", "S2", 220_000),
        ("c3", "S2", 180_000),
        ("c4", "S2", 150_000),
        ("c5", "S2", 120_000),
        ("d1", "S3", 230_000),
        ("d2", "S3", 200_000),
        ("d3", "S3", 170_000),
        ("d4", "S3", 140_000),
        ("d5", "S3", 110_000),
        ("e1", "S4", 190_000),
        ("u1", "S2", 420),
        ("u2", "S3", 510),
    ]
    .iter()
    .enumerate()
    {
        let (sid, bg) = router.claim_branch_for_backend(key, &coding_msgs, None, home);
        router.commit_session_branch(key, &sid, &coding_msgs, None, home);
        router.record_key_usage(key, home, Some(&json!({"prompt_tokens": tokens})));
        let (chosen, _) = router.pick_route(Some(key), &HashSet::new(), false, Some(home), &[]);
        assert_eq!(chosen.unwrap().name, *home);
        router.done(home);
        drop(bg);
        let mut st = state.lock().unwrap();
        st.homes.insert((*key).into(), (*home).into());
        st.tokens.insert((*key).into(), *tokens);
        st.last_ts.insert((*key).into(), now - idx as f64);
        host.sids.lock().unwrap().insert((*key).into(), format!("sid-{idx}"));
    }

    // Phase 1: Exact screenshot setup — S1 leased, S2 buried under 4 inflight, S3 idle (0r), S4 busy (1r).
    let mut live: BTreeMap<String, (String, String)> = BTreeMap::new();
    let skip = HashSet::new();
    let no_bar = || Vec::<String>::new();
    for (rid, key, forced) in [
        ("r-s2-1", "c1", "S2"),
        ("r-s2-2", "c2", "S2"),
        ("r-s2-3", "c3", "S2"),
        ("r-s2-4", "c4", "S2"),
        ("r-s4-1", "e1", "S4"),
    ] {
        let (chosen, _) = router.pick_route(Some(key), &skip, false, Some(forced), &[]);
        let b = chosen.unwrap().name;
        assert_eq!(b, forced);
        *state.lock().unwrap().real_inflight.entry(b.clone()).or_insert(0) += 1;
        mover.begin_key_request(key, true);
        live.insert(rid.to_string(), (key.to_string(), b));
    }

    // c5 (homed on S2) arrives while S2=4r, S3=0r, S4=1r -> MUST spill to idle S3, NOT busy S4!
    let (spilled, prev, claim) = router.pick_route_for_request(
        Some("c5"),
        &skip,
        false,
        None,
        cluster.as_ref(),
        &no_bar,
        true,
    );
    let spilled_name = spilled.unwrap().name;
    assert_eq!(
        spilled_name, "S3",
        "c5 must spill from S2(4r) onto idle S3(0r), not busy S4(1r)"
    );
    if let Some(p) = prev.filter(|p| p.name != spilled_name) {
        assert_eq!(p.name, "S2");
        state.lock().unwrap().homes.insert("c5".into(), spilled_name.clone());
        cluster.note_route_move("c5");
    }
    let _ = claim;
    *state
        .lock()
        .unwrap()
        .real_inflight
        .entry(spilled_name.clone())
        .or_insert(0) += 1;
    mover.begin_key_request("c5", true);
    live.insert("r-c5".into(), ("c5".into(), spilled_name));

    // Finish c5 on S3 and immediately trigger consider_key("c5") while S3=0r/6s and S4=0r/0s:
    // without note_route_move("c5") cooldown, Mover would immediately bounce c5 off S3 onto S4.
    if let Some((k, b)) = live.remove("r-c5") {
        let mut st = state.lock().unwrap();
        if let Some(v) = st.real_inflight.get_mut(&b) {
            *v = v.saturating_sub(1);
        }
        drop(st);
        mover.finish_key_request(&k);
        router.done(&b);
    }
    let saved_e1 = state.lock().unwrap().homes.insert("e1".into(), "S2".into());
    let saved_s4_inf = state.lock().unwrap().real_inflight.insert("S4".into(), 0);
    // Actually finish e1 on router too so Mover's snapshot truly sees S4 at 0r/0s (non-vacuous M1/M2 check).
    mover.finish_key_request("e1");
    router.done("S4");
    mover.consider_key("c5");
    while mover.process_next().await {}
    {
        let st = state.lock().unwrap();
        assert!(
            !st.moves.iter().any(|(_, k, _, _)| k == "c5"),
            "c5 must not be ping-ponged by Mover right after route_move: {:?}",
            st.moves
        );
    }
    if let Some(h) = saved_e1 {
        state.lock().unwrap().homes.insert("e1".into(), h);
    }
    if let Some(v) = saved_s4_inf {
        state.lock().unwrap().real_inflight.insert("S4".into(), v);
    }
    router.acquire_inflight("S4");
    mover.begin_key_request("e1", true);

    // Phase 2: 200-step deterministic pseudo-random torture loop (arrivals, completions, rebalance, lease rotation).
    let keys = ["c1", "c2", "c3", "c4", "c5", "d1", "d2", "d3", "d4", "d5", "e1"];
    let mut rng = Lcg(0xDEAD_BEEF_CAFE_BABEu64);
    for tick in 1..=200u64 {
        state.lock().unwrap().tick = tick;

        if !live.is_empty() && rng.next_usize(100) < 45 {
            let pick_i = rng.next_usize(live.len());
            let rid = live.keys().nth(pick_i).unwrap().clone();
            let (k, b) = live.remove(&rid).unwrap();
            if let Some(v) = state.lock().unwrap().real_inflight.get_mut(&b) {
                *v = v.saturating_sub(1);
            }
            mover.finish_key_request(&k);
            router.done(&b);
        }

        if rng.next_usize(100) < 55 {
            let k = keys[rng.next_usize(keys.len())];
            let (chosen, prev, _claim) = router.pick_route_for_request(
                Some(k),
                &skip,
                false,
                None,
                cluster.as_ref(),
                &no_bar,
                true,
            );
            let b = chosen.expect("3 healthy nodes must always serve").name;
            assert!(
                !state.lock().unwrap().leased.contains(&b),
                "tick {tick}: routed {k} onto leased node {b}"
            );
            {
                let mut st = state.lock().unwrap();
                *st.real_inflight.entry(b.clone()).or_insert(0) += 1;
                if let Some(p) = prev.filter(|p| p.name != b) {
                    st.homes.insert(k.to_string(), b.clone());
                    st.route_moves
                        .push((tick, k.to_string(), p.name, b.clone()));
                    drop(st);
                    cluster.note_route_move(k);
                }
            }
            mover.begin_key_request(k, true);
            live.insert(format!("t{tick}-{k}"), (k.to_string(), b));
        }

        if tick % 3 == 0 {
            mover.scan_rebalance();
            while mover.process_next().await {}
        }

        if tick == 100 {
            let mut st = state.lock().unwrap();
            st.leased.clear();
            st.leased.insert("S4".to_string());
            st.admits.insert("S1".into(), true);
            st.admits.insert("S4".into(), false);
        }
    }

    for (_rid, (k, b)) in std::mem::take(&mut live) {
        mover.finish_key_request(&k);
        router.done(&b);
    }

    // Hard invariant check over EVERY recorded Mover rebalance execution (true real_inflight!):
    let executed = exec.moves.lock().unwrap();
    assert!(!executed.is_empty(), "torture simulation must exercise Mover rebalance moves");
    for (k, src, dst, src_inf, dst_inf) in executed.iter() {
        assert!(
            dst_inf <= src_inf,
            "Mover moved {k} {src}({src_inf}r) -> {dst}({dst_inf}r): must never move onto strictly busier dst"
        );
        if *src_inf > 0 && *dst_inf > 0 {
            assert!(
                *src_inf >= *dst_inf + 2,
                "Mover moved {k} {src}({src_inf}r) -> {dst}({dst_inf}r): must not churn equal/near-equal active peers"
            );
        }
    }
    assert!(
        !state.lock().unwrap().route_moves.is_empty(),
        "torture simulation must exercise proxy route_move spills"
    );

    // Confirm substantial-first ordering on S2's active keys (tiny u1 must NOT precede heavy sessions).
    let s2_keys = host.active_session_keys("S2", 600.0);
    if let Some(u1_pos) = s2_keys.iter().position(|k| k == "u1") {
        let heavy_after = s2_keys[u1_pos + 1..]
            .iter()
            .any(|k| k.starts_with('c') || k.starts_with('d') || k.starts_with('e'));
        assert!(
            !heavy_after,
            "tiny utility key u1 ranked ahead of heavy session: {s2_keys:?}"
        );
    }

    // Router invariant: when home=(1r, 5 substantial) and other=(1r, 1 substantial), stay warm on home
    // (never spill 1r -> 1r just to flip 2r/1r into 1r/2r).
    let home_r = Router::builder(vec![spec("S2", 11312, "s2"), spec("S3", 11313, "s3")]).build();
    for k in ["h1", "h2", "h3", "h4", "h5"] {
        let (sid, bg) = home_r.claim_branch_for_backend(k, &coding_msgs, None, "S3");
        home_r.commit_session_branch(k, &sid, &coding_msgs, None, "S3");
        home_r.record_key_usage(k, "S3", Some(&json!({"prompt_tokens": 100_000})));
        let _ = home_r.pick_route(Some(k), &skip, false, Some("S3"), &[]);
        home_r.done("S3");
        drop(bg);
    }
    let (sid, bg) = home_r.claim_branch_for_backend("o1", &coding_msgs, None, "S2");
    home_r.commit_session_branch("o1", &sid, &coding_msgs, None, "S2");
    home_r.record_key_usage("o1", "S2", Some(&json!({"prompt_tokens": 100_000})));
    let _ = home_r.pick_route(Some("o1"), &skip, false, Some("S2"), &[]);
    home_r.done("S2");
    drop(bg);

    struct TwoNodeCluster;
    impl ClusterApi for TwoNodeCluster {
        fn fetch_enabled(&self) -> bool {
            true
        }
    }
    let _ = home_r.pick_route(Some("h1"), &skip, false, Some("S3"), &[]);
    let _ = home_r.pick_route(Some("o1"), &skip, false, Some("S2"), &[]);
    let (picked, _, _) = home_r.pick_route_for_request(
        Some("h2"),
        &skip,
        false,
        None,
        &TwoNodeCluster,
        &no_bar,
        true,
    );
    assert_eq!(
        picked.unwrap().name,
        "S3",
        "h2 homed on S3(1r, 5s) must stay warm instead of spilling onto S2(1r, 1s)"
    );
    home_r.done("S3");
    home_r.done("S2");
    home_r.done("S3");

    // Phase 3 (M3 killer): a Mover hold on src (S2 has 2 real + 1 Mover hold = 3) must NOT falsely
    // trigger a 2r -> 1r rebalance flip onto S4(1r, 0s).
    let dir3 = TempDir::new().unwrap();
    fs::write(dir3.path().join("fetch.on"), "").unwrap();
    let r3 = Arc::new(Router::builder(vec![
        spec("S2", 11312, "s2"),
        spec("S3", 11313, "s3"),
        spec("S4", 11314, "s4"),
    ]).build());
    let st3 = Arc::new(Mutex::new(TortureState {
        leased: HashSet::new(),
        tp_width: HashMap::from([("S2".into(), 1), ("S3".into(), 1), ("S4".into(), 1)]),
        admits: HashMap::from([("S2".into(), true), ("S3".into(), true), ("S4".into(), true)]),
        homes: HashMap::from([
            ("m1".into(), "S2".into()),
            ("m2".into(), "S2".into()),
            ("m3".into(), "S2".into()),
        ]),
        real_inflight: HashMap::from([("S2".into(), 2), ("S3".into(), 0), ("S4".into(), 1)]),
        tokens: HashMap::from([("m1".into(), 50_000), ("m2".into(), 50_000), ("m3".into(), 50_000)]),
        last_ts: HashMap::new(),
        moves: Vec::new(),
        route_moves: Vec::new(),
        tick: 0,
    }));
    let host3 = Arc::new(TortureHost {
        layout_dir: dir3.path().to_path_buf(),
        router: Arc::clone(&r3),
        state: Arc::clone(&st3),
        sids: Mutex::new(HashMap::from([
            ("m1".into(), "s1".into()),
            ("m2".into(), "s2".into()),
            ("m3".into(), "s3".into()),
        ])),
    });
    let exec3 = Arc::new(RecordingExec {
        host: Arc::clone(&host3),
        moves: Mutex::new(Vec::new()),
    });
    let mover3 = Arc::new(Mover::new(
        MoverConfig { enabled: true, interval_s: 0.1, max_concurrent: 2 },
        Arc::clone(&host3) as Arc<dyn MoverHost>,
        Arc::clone(&exec3) as Arc<dyn MoveTransferExecutor>,
    ));
    // Real inflight: S2=2, S3=1 (busy with something), S4=1.
    r3.acquire_inflight("S2");
    r3.acquire_inflight("S2");
    r3.acquire_inflight("S3");
    r3.acquire_inflight("S4");
    // Hold 1 queued Mover slot on S2 (so router reports S2=3 while real S2=2).
    assert!(mover3.enqueue("m1", "S2", Some("S3"), mlx_router::cluster::mover::MoveKind::Evacuate, false));
    assert!(
        !mover3.consider_key("m2"),
        "Mover hold on S2 (inflight 2 real + 1 hold = 3 vs S4=1) must NOT trigger a 2r -> 1r rebalance flip"
    );
}
