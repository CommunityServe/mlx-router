//! Phase 1 Track 3 integration tests: shadow loop, prefill counter presence veto,
//! persistence/restore/tombstone ordering, and never-mutates-live-layout guarantee.

use std::sync::{Arc, Mutex};

use mlx_router::router::Router;
use mlx_router::sampler::{BackendSampler, RawBackendPoll};
use mlx_router::server::WiredCluster;
use mlx_router::solver::model::{CompletionObs, PollSample, SessionPhase, SessionPoll};
use mlx_router::solver::policy::WaiterSnapshot;
use mlx_router::solver::signature::{NodeHwProfile, TopologyClass, UnitSignature};
use mlx_router::solver::sim::{GroupSpec, Partition, RoutingPolicy, SimJob, TransitionParams};
use mlx_router::solver::{SolverConfig, SolverEngine, SolverObs, SolverPolicy, TickDecision, WorkloadSnapshot};
use mlx_router::stats::{MetaKey, StatsStore, MAX_META_VALUE_BYTES};
use mlx_router::types::{
    BackendConfig, BackendSpec, SwitchGroupConfig,
};
use serde_json::json;
use tempfile::TempDir;

fn single_sig(node: &str, model: &str) -> UnitSignature {
    let prof = NodeHwProfile::from_raw(node, Some("M5 Ultra"), Some(80), Some(256)).unwrap();
    UnitSignature::canonicalize(
        model,
        "build-1",
        0,
        vec![prof],
        TopologyClass::SingleNode,
        &[vec![0u8]],
    )
    .unwrap()
}

fn single_group(name: &str, sig: UnitSignature) -> GroupSpec {
    GroupSpec {
        name: name.to_string(),
        members: vec![name.to_string()],
        leader: name.to_string(),
        signature: sig,
        width: 1,
        max_slots: 4,
        room_mib: 65536,
        floor_mib: 16384,
        transfer_open: true,
        healthy: true,
        leased_or_sidecar: false,
    }
}

fn shadow_workload(now_s: f64, sig1: UnitSignature, sig2: UnitSignature, jobs: Vec<SimJob>) -> WorkloadSnapshot {
    let p1 = Partition::from_groups(vec![
        single_group("S1", sig1.clone()),
        single_group("S2", sig2.clone()),
    ]);
    let merged_prof = vec![
        NodeHwProfile::from_raw("S1", Some("M5 Ultra"), Some(80), Some(256)).unwrap(),
        NodeHwProfile::from_raw("S2", Some("M5 Ultra"), Some(80), Some(256)).unwrap(),
    ];
    let merged_sig = UnitSignature::canonicalize(
        &sig1.model_id,
        "build-1",
        0,
        merged_prof,
        TopologyClass::FullMesh,
        &[vec![0, 1], vec![1, 0]],
    )
    .unwrap();
    let p2 = Partition::from_groups(vec![GroupSpec {
        name: "P12".to_string(),
        members: vec!["S1".to_string(), "S2".to_string()],
        leader: "S1".to_string(),
        signature: merged_sig,
        width: 2,
        max_slots: 4,
        room_mib: 65536,
        floor_mib: 16384,
        transfer_open: true,
        healthy: true,
        leased_or_sidecar: false,
    }]);
    WorkloadSnapshot {
        now_s,
        snapshot_skew_s: 0.0,
        current_partition: p1,
        candidates: vec![p2],
        jobs,
        transition: TransitionParams::default(),
        partial_timeout_partition: None,
        manual_mode_auto: true,
        manual_epoch: 1,
        current_tenure: 1,
        calm_s: 10.0,
        down_drain_s: 5.0,
        hold_s: 30.0,
        waiters: WaiterSnapshot {
            total_waiters: 0,
            own_action_hold_waiters: 0,
        },
        has_active_lease_or_sidecar: false,
        routing_policy: RoutingPolicy::ActualLegacyRouter,
    }
}

fn decode_poll(ts: f64, sig: UnitSignature, gen: i64, prefill_total: Option<f64>) -> PollSample {
    PollSample {
        ts,
        instance_id: "S1".to_string(),
        tenure: 1,
        signature: sig,
        process_start_s: Some(100.0),
        prefill_tokens_total: prefill_total,
        c_dec: 1,
        c_pre: 0,
        ctx_mean: 2048.0,
        sessions: vec![SessionPoll {
            router_id: Some("r1".to_string()),
            phase: SessionPhase::Decode,
            generated_tokens: gen,
            prefill_done: Some(0),
            context_tokens: 2048,
        }],
        router_id_coverage_frac: 1.0,
        is_leader: true,
        is_reserved: false,
        is_draining: false,
        is_borrowed: false,
        is_sidecar: false,
        boundary_straddling: false,
    }
}

#[test]
fn sampler_hook_preserves_missing_prefill_tokens_total_as_none() {
    let spec = BackendSpec::from_config(&BackendConfig {
        name: "S1".to_string(),
        url: "http://127.0.0.1:11301".to_string(),
        box_name: "studio1".to_string(),
        mem_total_gb: Some(256.0),
        chip: Some("M5 Ultra".to_string()),
        cpu_cores: Some(28),
        gpu_cores: Some(80),
    })
    .unwrap();
    let sampler = BackendSampler::new(vec![spec], None, 1.0, 10);
    let captured: Arc<Mutex<Vec<RawBackendPoll>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);
    sampler.set_solver_poll_hook(Arc::new(move |poll| {
        cap_clone.lock().unwrap().push(poll);
    }));

    // Missing `prefill_tokens_total` must stay `None` (not `0.0`).
    sampler.ingest_sample(
        "S1",
        Some(json!({
            "gauges": {"requests_running": 1, "process_start_time_seconds": 100.0},
            "counters": {"generation_tokens_total": 10},
            "sessions": []
        })),
        String::new(),
        1000.0,
    );
    // Present `prefill_tokens_total` must be `Some(42.0)`.
    sampler.ingest_sample(
        "S1",
        Some(json!({
            "gauges": {"requests_running": 1, "process_start_time_seconds": 100.0},
            "counters": {"generation_tokens_total": 20, "prefill_tokens_total": 42.0},
            "sessions": []
        })),
        String::new(),
        1001.0,
    );

    let polls = captured.lock().unwrap();
    assert_eq!(polls.len(), 2);
    assert_eq!(polls[0].prefill_tokens_total, None);
    assert_eq!(polls[1].prefill_tokens_total, Some(42.0));
}

#[test]
fn shadow_loop_persistence_restore_rejection_and_tombstone_ordering() {
    let sig1 = single_sig("S1", "Qwen3");
    let sig2 = single_sig("S2", "Qwen3");
    let cfg = SolverConfig {
        policy: SolverPolicy::Shadow,
        ..Default::default()
    };

    // 1. Veto missing prefill_tokens_total; ingest valid completion + pure decode polls.
    let engine = SolverEngine::new(cfg.clone()).unwrap();
    let wl = shadow_workload(1000.0, sig1.clone(), sig2.clone(), vec![]);
    let out0 = engine.tick(&wl);
    assert_eq!(out0.decision, TickDecision::KeepCurrent);

    engine.ingest(SolverObs::Poll(decode_poll(1000.0, sig1.clone(), 10, None)));
    engine.ingest(SolverObs::Poll(decode_poll(1001.0, sig1.clone(), 40, None)));
    let snap_after_missing = engine.snapshot();
    assert!(
        snap_after_missing
            .reject_counts
            .contains_key(&mlx_router::solver::model::ObsRejectReason::MissingPrefillCounter),
        "missing prefill_tokens_total must be rejected instead of treated as 0.0"
    );

    engine.ingest(SolverObs::Completion(CompletionObs {
        ts: 1001.0,
        instance_id: "S1".to_string(),
        tenure: 1,
        signature: sig1.clone(),
        prompt_tokens: 1024,
        cached_tokens: 256,
        prompt_tokens_incomplete: false,
        finish_ok: true,
        client_gone: false,
        ttft_ms: 150.0,
        fetch_ms: 30.0,
        admission_hold_ms: 0.0,
        ctx_tokens: 1024.0,
    }));
    assert!(engine.is_dirty());
    let (dgen, posterior_json) = engine
        .export_posterior_json(MAX_META_VALUE_BYTES)
        .expect("dirty posterior must export");
    assert_eq!(dgen, 1);

    // 2. Persist with 0 request rows in StatsStore and restore cleanly.
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stats.db");
    let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
    assert_eq!(
        store.upsert_meta_blocking(MetaKey::SolverPosteriorV1, Some(posterior_json.clone()), dgen),
        Ok(dgen)
    );
    engine.ack_dirty(dgen);
    assert!(!engine.is_dirty());

    let restored_raw = store
        .read_meta_blocking(MetaKey::SolverPosteriorV1)
        .expect("posterior must persist with 0 request rows");
    let restored = SolverEngine::from_restored_json(cfg.clone(), &restored_raw, 1010.0)
        .expect("valid posterior must restore");
    assert_eq!(restored.snapshot().model_count, 1);
    assert!(!restored.is_dirty());

    // 3. Reject corrupt, oversized, and stale JSON.
    assert!(SolverEngine::from_restored_json(cfg.clone(), "{not-json", 1010.0).is_err());
    let oversized = "x".repeat(MAX_META_VALUE_BYTES + 1);
    assert!(SolverEngine::from_restored_json(cfg.clone(), &oversized, 1010.0).is_err());
    assert!(
        SolverEngine::from_restored_json(cfg.clone(), &restored_raw, 1000.0 + 8.0 * 86_400.0)
            .is_err(),
        "stale posterior past TTL must be rejected"
    );

    // 4. Ordered tombstone on fallback latch prevents earlier queued upsert from resurrecting.
    let (tx_ack, rx_ack) = std::sync::mpsc::sync_channel(1);
    assert!(store.upsert_meta_try(
        MetaKey::SolverPosteriorV1,
        Some(posterior_json),
        10,
        Some(tx_ack),
    ));
    let (tb_ack, tb_rx) = std::sync::mpsc::sync_channel(1);
    assert!(store.upsert_meta_try(MetaKey::SolverPosteriorV1, None, 11, Some(tb_ack)));
    assert_eq!(rx_ack.recv().unwrap(), Ok(10));
    assert_eq!(tb_rx.recv().unwrap(), Ok(11));
    assert_eq!(store.read_meta_blocking(MetaKey::SolverPosteriorV1), None);

    store.shutdown_checked().unwrap();
}

#[test]
fn sampler_hook_preserves_null_generated_tokens_as_none() {
    let spec = BackendSpec::from_config(&BackendConfig {
        name: "S1".to_string(),
        url: "http://127.0.0.1:11301".to_string(),
        box_name: "studio1".to_string(),
        mem_total_gb: Some(256.0),
        chip: Some("M5 Ultra".to_string()),
        cpu_cores: Some(28),
        gpu_cores: Some(80),
    })
    .unwrap();
    let sampler = BackendSampler::new(vec![spec], None, 1.0, 10);
    let captured: Arc<Mutex<Vec<RawBackendPoll>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);
    sampler.set_solver_poll_hook(Arc::new(move |poll| {
        cap_clone.lock().unwrap().push(poll);
    }));
    sampler.ingest_sample(
        "S1",
        Some(json!({
            "gauges": {"requests_running": 1, "process_start_time_seconds": 100.0},
            "counters": {"prefill_tokens_total": 0.0},
            "sessions": [
                {"router_id": "r1", "phase": "decode", "generated_tokens": null, "context_tokens": 2048},
                {"router_id": "r2", "phase": "decode", "generated_tokens": "bad", "context_tokens": 2048},
                {"router_id": "r3", "phase": "decode", "generated_tokens": 12, "context_tokens": 2048},
            ]
        })),
        String::new(),
        1000.0,
    );
    let polls = captured.lock().unwrap();
    assert_eq!(polls.len(), 1);
    assert_eq!(polls[0].sessions[0].generated_tokens, None);
    assert_eq!(polls[0].sessions[1].generated_tokens, None);
    assert_eq!(polls[0].sessions[2].generated_tokens, Some(12));
}

#[test]
fn posterior_compaction_fits_50_signatures_in_64kib() {
    let cfg = SolverConfig {
        policy: SolverPolicy::Shadow,
        ..Default::default()
    };
    let engine = SolverEngine::new(cfg.clone()).unwrap();
    let mut groups = Vec::new();
    let mut sigs = Vec::new();
    for i in 0..50usize {
        let node = format!("S{i}");
        let prof = NodeHwProfile::from_raw(&node, Some("M5 Ultra"), Some(80), Some(256)).unwrap();
        let sig = UnitSignature::canonicalize(
            "Qwen3",
            &format!("build-{i:03}"),
            0,
            vec![prof],
            TopologyClass::SingleNode,
            &[vec![0u8]],
        )
        .unwrap();
        groups.push(single_group(&node, sig.clone()));
        sigs.push((node, sig));
    }
    let wl = WorkloadSnapshot {
        now_s: 1000.0,
        snapshot_skew_s: 0.0,
        current_partition: Partition::from_groups(groups),
        candidates: vec![],
        jobs: vec![],
        transition: TransitionParams::default(),
        partial_timeout_partition: None,
        manual_mode_auto: true,
        manual_epoch: 1,
        current_tenure: 1,
        calm_s: 10.0,
        down_drain_s: 5.0,
        hold_s: 30.0,
        waiters: WaiterSnapshot {
            total_waiters: 0,
            own_action_hold_waiters: 0,
        },
        has_active_lease_or_sidecar: false,
        routing_policy: RoutingPolicy::ActualLegacyRouter,
    };
    let _ = engine.tick(&wl);
    for (i, (node, sig)) in sigs.iter().enumerate() {
        engine.ingest(SolverObs::Completion(CompletionObs {
            ts: 1000.0 + i as f64 * 0.01,
            instance_id: node.clone(),
            tenure: 1,
            signature: sig.clone(),
            prompt_tokens: 1024,
            cached_tokens: 256,
            prompt_tokens_incomplete: false,
            finish_ok: true,
            client_gone: false,
            ttft_ms: 150.0,
            fetch_ms: 30.0,
            admission_hold_ms: 0.0,
            ctx_tokens: 1024.0,
        }));
    }
    let (_dgen, compact) = engine
        .export_posterior_json(MAX_META_VALUE_BYTES)
        .expect("50 signatures must compact to fit within 64 KiB");
    assert!(
        compact.len() <= MAX_META_VALUE_BYTES,
        "compacted posterior {} bytes exceeds {}",
        compact.len(),
        MAX_META_VALUE_BYTES
    );
    let restored = SolverEngine::from_restored_json(cfg, &compact, 1010.0)
        .expect("compacted posterior must restore cleanly");
    assert!(restored.snapshot().model_count > 0);
}

async fn spawn_tp1_stub() -> u16 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let body = json!({
        "mode": "tp1",
        "n": 1,
        "high_water": 1,
        "state": "idle",
        "role": "none",
        "peers": 0,
        "progress": null,
        "quarantined": false,
        "admitting": true,
        "in_flight": 0,
        "stalled_ms": 0,
        "failure": "",
        "failure_rank": null,
        "clock_ms": null,
        "room_mib": 20000,
        "build_id": "test",
        "cache_rdma": true
    })
    .to_string();
    tokio::spawn(async move {
        let mut buf = [0u8; 4096];
        while let Ok((mut sock, _)) = listener.accept().await {
            let _ = sock.read(&mut buf).await;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
    });
    port
}

#[tokio::test]
async fn shadow_mode_never_mutates_live_layout_under_four_active_decodes() {
    let dir = TempDir::new().unwrap();
    let p1 = spawn_tp1_stub().await;
    let p2 = spawn_tp1_stub().await;
    let mut cfg = mlx_router::config::default_config();
    cfg.listen = "127.0.0.1:0".to_string();
    cfg.backends = [("S1", p1), ("S2", p2)]
        .into_iter()
        .enumerate()
        .map(|(i, (name, port))| BackendConfig {
            name: name.to_string(),
            url: format!("http://127.0.0.1:{port}"),
            box_name: format!("studio{}", i + 1),
            mem_total_gb: Some(256.0),
            chip: Some("M5 Ultra".to_string()),
            cpu_cores: Some(28),
            gpu_cores: Some(80),
        })
        .collect();
    let key_path = dir.path().join("internal.key");
    std::fs::write(&key_path, "test-internal-key\n").unwrap();
    cfg.cluster.enabled = true;
    cfg.cluster.internal_key_file = Some(key_path.to_string_lossy().to_string());
    cfg.cluster.layout_dir = dir.path().to_string_lossy().to_string();
    cfg.cluster.peer_fetch.enabled = false;
    cfg.cluster.mover.enabled = false;
    cfg.cluster.watchdog.enabled = false;
    cfg.cluster.switcher.enabled = true;
    cfg.cluster.switcher.groups = Some(
        [(
            "P12".to_string(),
            SwitchGroupConfig {
                members: vec!["S1".to_string(), "S2".to_string()],
                coordinator: "127.0.0.1:11442".to_string(),
            },
        )]
        .into_iter()
        .collect(),
    );
    cfg.cluster.switcher.solver.policy = SolverPolicy::Shadow;
    cfg.cluster.switcher.solver.probe_enabled = false;

    let specs: Vec<BackendSpec> = cfg
        .backends
        .iter()
        .map(|b| BackendSpec::from_config(b).unwrap())
        .collect();
    let router = Router::builder(specs.clone()).build();
    let sampler = BackendSampler::new(specs, None, 1.0, 10);
    let db_path = dir.path().join("stats.db");
    let store = StatsStore::open(Some(&db_path), 0.15).unwrap();
    let solver = Arc::new(SolverEngine::new(cfg.cluster.switcher.solver.clone()).unwrap());
    let wired = WiredCluster::new_with_deps(
        &cfg,
        Arc::clone(&router),
        Some(Arc::clone(&sampler) as Arc<dyn mlx_router::types::SamplerApi>),
        None,
        None,
        solver,
        Some(Arc::clone(&store)),
        None,
    )
    .unwrap();
    sampler.set_solver_poll_hook(wired.sampler_poll_hook());
    sampler.set_solver_poll_failure_hook(wired.sampler_poll_failure_hook());
    wired.prime_switcher().await;

    let _g1 = router.generation_guard();
    let _g2 = router.generation_guard();
    let _g3 = router.generation_guard();
    let _g4 = router.generation_guard();

    let (mode_before, n_before) = mlx_router::types::ClusterApi::layout_mode_n(wired.as_ref());
    wired.solver_tick_once();
    let now_s = wired.solver_engine().snapshot().last_tick_s.expect("shadow tick must advance clock");

    // Feed polls through the real sampler hook (proves polls are not dropped).
    for step in 0..9 {
        sampler.ingest_sample(
            "S1",
            Some(json!({
                "model": "Qwen3",
                "build_id": "b1",
                "gauges": {"requests_running": 1, "process_start_time_seconds": 100.0},
                "counters": {"prefill_tokens_total": 0.0},
                "sessions": [
                    {"router_id": "r1", "phase": "decode", "generated_tokens": 10 + step * 20, "context_tokens": 2048}
                ]
            })),
            String::new(),
            now_s + step as f64,
        );
    }
    // Tick once to register updated build/model and drain the clean 9-poll PureDecode window.
    wired.solver_tick_once();
    let snap_before_comp = wired.solver_engine().snapshot();
    assert!(
        snap_before_comp.obs_ingested > 0,
        "clean 9-poll PureDecode window must ingest before any completion: rejects={:?}",
        snap_before_comp.reject_counts
    );
    assert!(
        snap_before_comp
            .buckets
            .iter()
            .any(|b| b.key.contains("PureDecode") && b.count > 0),
        "PureDecode bucket coverage must be non-empty before completion: {:?}",
        snap_before_comp.buckets
    );
    let t_comp = snap_before_comp.last_tick_s.unwrap();
    let ingested_before_comp = snap_before_comp.obs_ingested;
    wired.completion_hook()(mlx_router::proxy::SolverCompletionReport {
        ts: t_comp,
        backend_name: "S1".to_string(),
        model: Some("client-alias".to_string()),
        prompt_tokens: 1024,
        cached_tokens: 256,
        ttft_ms: 150.0,
        fetch_ms: 30.0,
        admission_hold_ms: 0.0,
    });
    // Shutdown flush must drain the queued completion before writing SQLite.
    wired.flush_solver_blocking();

    let (mode_after, n_after) = mlx_router::types::ClusterApi::layout_mode_n(wired.as_ref());
    assert_eq!((mode_before, n_before), (mode_after, n_after));
    let snap = wired.solver_engine().snapshot();
    assert_eq!(snap.policy, SolverPolicy::Shadow);
    assert_eq!(snap.mode, "shadow");
    assert!(snap.healthy);
    assert!(
        snap.obs_ingested > ingested_before_comp,
        "queued completion must be drained and trained after poll window"
    );
    assert!(
        store.read_meta_blocking(MetaKey::SolverPosteriorV1).is_some(),
        "shutdown flush must persist drained completion checkpoint to SQLite"
    );
    assert!(
        snap.last_action.is_none(),
        "shadow mode must never propose or apply switch actions"
    );
    store.shutdown_checked().unwrap();
}
