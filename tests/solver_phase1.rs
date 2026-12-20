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
    AppConfig, BackendConfig, BackendSpec, ClusterConfig, DisplayConfig, FeedConfig, MirrorConfig,
    MoverConfig, PeerFetchConfig, RequestLogConfig, SamplerConfig, SidecarConfig, StatsConfig,
    StickyConfig, SwitchGroupConfig, SwitcherConfig, TransportMode, WatchdogConfig,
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

#[tokio::test]
async fn shadow_mode_never_mutates_live_layout_under_four_active_decodes() {
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig {
        listen: "127.0.0.1:0".to_string(),
        title: "test".to_string(),
        api_key_env: None,
        api_key_file: None,
        read_timeout_s: 30.0,
        probe_ttl_s: 3.0,
        backends: vec![
            BackendConfig {
                name: "S1".to_string(),
                url: "http://127.0.0.1:11301".to_string(),
                box_name: "studio1".to_string(),
                mem_total_gb: Some(256.0),
                chip: Some("M5 Ultra".to_string()),
                cpu_cores: Some(28),
                gpu_cores: Some(80),
            },
            BackendConfig {
                name: "S2".to_string(),
                url: "http://127.0.0.1:11302".to_string(),
                box_name: "studio2".to_string(),
                mem_total_gb: Some(256.0),
                chip: Some("M5 Ultra".to_string()),
                cpu_cores: Some(28),
                gpu_cores: Some(80),
            },
        ],
        sticky: StickyConfig {
            table_size: 128,
            file: None,
        },
        request_log: RequestLogConfig {
            path: None,
            max_mb: 10.0,
        },
        feed: FeedConfig {
            size: 100,
            prompt_tail_chars: 200,
        },
        sampler: SamplerConfig {
            interval_s: 1.0,
            history: 10,
        },
        display: DisplayConfig {
            enabled: false,
            nodes: vec![],
            layout: "auto".to_string(),
            rotate_s: 10.0,
            ttl_s: 30.0,
            ingest_key_file: None,
            state_file: None,
            dim: None,
            tz: "UTC".to_string(),
            ha_dim: None,
            mirror: MirrorConfig {
                enabled: false,
                url: None,
                key_file: None,
            },
        },
        cluster: ClusterConfig {
            enabled: true,
            layout_dir: dir.path().to_string_lossy().to_string(),
            internal_key_file: None,
            cache_transfer_key_file: None,
            backend_api_key_file: None,
            members: Default::default(),
            node_addrs: Default::default(),
            rdma_links: vec![],
            window_ports: vec![],
            peer_fetch: PeerFetchConfig {
                enabled: false,
                transport: TransportMode::Auto,
                timeout_s: 5.0,
                offer_grace_ms: 5000,
                min_bytes_per_s: 1_000_000,
            },
            mover: MoverConfig {
                enabled: false,
                interval_s: 1.0,
                max_concurrent: 1,
            },
            switcher: SwitcherConfig {
                enabled: true,
                leader: None,
                up_stable_s: 1.0,
                calm_s: 10.0,
                backoff_s: 10.0,
                hold_max_s: 2.0,
                down_drain_s: 5.0,
                recover_hold_s: 10.0,
                recover_hold_max: 8,
                tp4_floor_mib: 16384,
                hold_s: 30.0,
                tp2_floor_mib: 16384,
                groups: Some(
                    [(
                        "P12".to_string(),
                        SwitchGroupConfig {
                            members: vec!["S1".to_string(), "S2".to_string()],
                            coordinator: "127.0.0.1:11442".to_string(),
                        },
                    )]
                    .into_iter()
                    .collect(),
                ),
                solver: SolverConfig {
                    policy: SolverPolicy::Shadow,
                    ..Default::default()
                },
            },
            watchdog: WatchdogConfig {
                enabled: false,
                poll_s: 1.0,
                stall_s: 10.0,
                prefill_stall_s: 20.0,
            },
        },
        stats: StatsConfig {
            enabled: false,
            db_path: None,
            electricity_usd_per_kwh: 0.15,
        },
        sidecar: SidecarConfig::default(),
    };
    cfg.cluster.switcher.solver.probe_enabled = false;

    let specs: Vec<BackendSpec> = cfg
        .backends
        .iter()
        .map(|b| BackendSpec::from_config(b).unwrap())
        .collect();
    let router = Router::builder(specs).build();
    let wired = WiredCluster::new(&cfg, Arc::clone(&router), None, None).unwrap();

    // Hold 4 active decodes via router generation guards and drive shadow ticks.
    let _g1 = router.generation_guard();
    let _g2 = router.generation_guard();
    let _g3 = router.generation_guard();
    let _g4 = router.generation_guard();

    let (mode_before, n_before) = mlx_router::types::ClusterApi::layout_mode_n(wired.as_ref());
    for _ in 0..5 {
        wired.solver_tick_once();
    }
    let (mode_after, n_after) = mlx_router::types::ClusterApi::layout_mode_n(wired.as_ref());
    assert_eq!((mode_before, n_before), (mode_after, n_after));
    let snap = wired.solver_engine().snapshot();
    assert_eq!(snap.policy, SolverPolicy::Shadow);
    assert_eq!(snap.mode, "shadow");
    assert!(snap.healthy);
    assert!(
        snap.last_action.is_none(),
        "shadow mode must never propose or apply switch actions"
    );
}
