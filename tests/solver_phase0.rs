//! Integration tests for Phase 0 pure `mlx_router::solver`.

use std::fs;
use std::path::Path;

use mlx_router::solver::model::{CompletionObs, PollSample, SessionPhase, SessionPoll};
use mlx_router::solver::policy::WaiterSnapshot;
use mlx_router::solver::signature::{NodeHwProfile, TopologyClass, UnitSignature};
use mlx_router::solver::sim::{
    generate_candidates, GroupSpec, Partition, RoutingPolicy, SimJob, TransitionParams,
};
use mlx_router::solver::{
    SolverConfig, SolverEngine, SolverObs, SolverPolicy, TickDecision, WorkloadSnapshot,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct ReplayFixture {
    policy: SolverPolicy,
    horizon_s: f64,
    steps: Vec<ReplayStep>,
}

#[derive(Debug, Deserialize)]
struct ReplayStep {
    ts: f64,
    label: String,
    active_decodes: usize,
    manual_auto: bool,
    lease_active: bool,
    skew_s: f64,
    expected_decision: String,
}

fn sig_for_nodes(build: &str, nodes: &[&str], k_edge: u8) -> UnitSignature {
    let profs: Vec<NodeHwProfile> = nodes
        .iter()
        .map(|n| NodeHwProfile::from_raw(n, Some("M5 Ultra"), Some(80), Some(512)).unwrap())
        .collect();
    let n = profs.len();
    let mut mat = vec![vec![0u8; n]; n];
    for (i, row) in mat.iter_mut().enumerate() {
        for (j, cell) in row.iter_mut().enumerate() {
            if i != j {
                *cell = k_edge;
            }
        }
    }
    let topo = if n == 1 {
        TopologyClass::SingleNode
    } else {
        TopologyClass::FullMesh
    };
    UnitSignature::canonicalize("test-model", build, 0, profs, topo, &mat).unwrap()
}

fn group(name: &str, members: Vec<&str>, build: &str, k_edge: u8, room_mib: u64, floor_mib: u64) -> GroupSpec {
    let sig = sig_for_nodes(build, &members, k_edge);
    let leader = members[0].to_string();
    let width = members.len() as u8;
    GroupSpec {
        name: name.to_string(),
        members: members.into_iter().map(str::to_string).collect(),
        leader,
        signature: sig,
        width,
        max_slots: 8,
        room_mib,
        floor_mib,
        transfer_open: true,
        healthy: true,
        leased_or_sidecar: false,
    }
}

fn make_workload(
    ts: f64,
    cur: Partition,
    cands: Vec<Partition>,
    active_decodes: usize,
    manual_auto: bool,
    lease_active: bool,
    skew_s: f64,
) -> WorkloadSnapshot {
    let jobs: Vec<SimJob> = (0..active_decodes)
        .map(|i| SimJob {
            id: i as u64,
            sticky_key: None,
            home_group: None,
            arrival_s: 0.0,
            prefill_remaining: 0.0,
            decode_remaining: 4_000.0,
            ctx_tokens: 4_096.0,
            kv_bytes: 0,
            is_active: false,
        })
        .collect();
    WorkloadSnapshot {
        now_s: ts,
        snapshot_skew_s: skew_s,
        current_partition: cur,
        candidates: cands,
        jobs,
        transition: TransitionParams::default(),
        partial_timeout_partition: None,
        manual_mode_auto: manual_auto,
        manual_epoch: 1,
        current_tenure: 1,
        calm_s: 120.0,
        down_drain_s: 60.0,
        hold_s: 30.0,
        waiters: WaiterSnapshot {
            total_waiters: 0,
            own_action_hold_waiters: 0,
        },
        has_active_lease_or_sidecar: lease_active,
        routing_policy: RoutingPolicy::ActualLegacyRouter,
    }
}

fn feed_decode_window(engine: &SolverEngine, instance: &str, sig: &UnitSignature, start_ts: f64, c_dec: u32, tok_per_sec: u64) {
    let mut gen = 0i64;
    for sec in 0..=4u64 {
        let sessions: Vec<SessionPoll> = (0..c_dec)
            .map(|i| SessionPoll {
                router_id: Some(format!("r{i}")),
                phase: SessionPhase::Decode,
                generated_tokens: gen / c_dec.max(1) as i64,
                prefill_done: None,
                context_tokens: 4096,
            })
            .collect();
        engine.ingest(SolverObs::Poll(PollSample {
            ts: start_ts + sec as f64,
            instance_id: instance.to_string(),
            tenure: 1,
            signature: sig.clone(),
            process_start_s: Some(1000.0),
            prefill_tokens_total: Some(500.0),
            c_dec,
            c_pre: 0,
            ctx_mean: 4096.0,
            sessions,
            router_id_coverage_frac: 1.0,
            is_leader: true,
            is_reserved: false,
            is_draining: false,
            is_borrowed: false,
            is_sidecar: false,
            boundary_straddling: false,
        }));
        gen += tok_per_sec as i64;
    }
}

#[test]
fn replay_sanitized_control_law_fixture() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/solver_control_replay.json");
    let raw = fs::read_to_string(&path).expect("read replay fixture");
    let fixture: ReplayFixture = serde_json::from_str(&raw).expect("parse replay fixture");

    let cfg = SolverConfig {
        policy: fixture.policy,
        horizon_s: fixture.horizon_s,
        ..Default::default()
    };
    let engine = SolverEngine::new(cfg).expect("valid engine");

    let tp1_groups = vec![
        group("T1", vec!["s1"], "b1", 0, 200_000, 100_000),
        group("T2", vec!["s2"], "b1", 0, 200_000, 100_000),
        group("T3", vec!["s3"], "b1", 0, 200_000, 100_000),
        group("T4n", vec!["s4"], "b1", 0, 200_000, 100_000),
    ];
    let tp2_groups = vec![
        group("P12", vec!["s1", "s2"], "b1", 2, 200_000, 100_000),
        group("P34", vec!["s3", "s4"], "b1", 2, 200_000, 100_000),
    ];
    let tp4_groups = vec![group("T4", vec!["s1", "s2", "s3", "s4"], "b1", 2, 200_000, 100_000)];

    let p_tp1 = Partition::from_groups(tp1_groups.clone());
    let p_tp2 = Partition::from_groups(tp2_groups.clone());
    let p_tp4 = Partition::from_groups(tp4_groups.clone());

    // Seed empirical rates via live poll windows so 4xTP1 clearly dominates 4 concurrent decodes.
    for round in 0..8 {
        let base = 1000.0 + round as f64 * 10.0;
        feed_decode_window(&engine, "s1", &tp1_groups[0].signature, base, 1, 120);
        feed_decode_window(&engine, "s1", &tp2_groups[0].signature, base + 5.0, 2, 150);
    }

    let mut all_groups = tp1_groups;
    all_groups.extend(tp2_groups);
    all_groups.extend(tp4_groups);
    let cands = generate_candidates(&p_tp2, &all_groups, false);
    assert!(cands.iter().any(|p| p.id == p_tp1.id));
    assert!(cands.iter().any(|p| p.id == p_tp2.id));
    assert!(cands.iter().any(|p| p.id == p_tp4.id));

    let mut proposed_count = 0usize;
    for step in fixture.steps {
        let wl = make_workload(
            2000.0 + step.ts,
            p_tp2.clone(),
            cands.clone(),
            step.active_decodes,
            step.manual_auto,
            step.lease_active,
            step.skew_s,
        );
        let outcome = engine.tick(&wl);
        match step.expected_decision.as_str() {
            "noop" => assert!(matches!(outcome.decision, TickDecision::NoOp), "step {}", step.label),
            "keep" => assert!(matches!(outcome.decision, TickDecision::KeepCurrent), "step {}", step.label),
            "any" => {
                if let TickDecision::Proposed(act) = outcome.decision {
                    proposed_count += 1;
                    assert_eq!(act.manual_epoch, 1);
                    assert!(act.solver_rev >= 1);
                    assert_eq!(act.target_groups.len(), 4);
                }
            }
            other => panic!("unknown expected_decision {other}"),
        }
    }
    assert_eq!(proposed_count, 1, "sustained 4-stream surge must propose 4xTP1 exactly once");

    // Auth boundary check: public_summary() emits strictly {policy, mode, healthy}.
    let pub_json = serde_json::to_value(engine.public_summary()).expect("serialize public summary");
    let obj = pub_json.as_object().expect("json object");
    assert_eq!(obj.len(), 3);
    assert_eq!(obj["policy"], "solver");
    assert_eq!(obj["mode"], "solver");
    assert_eq!(obj["healthy"], true);
}

#[test]
fn engine_build_change_starts_fresh_prior_and_shadow_never_proposes() {
    let engine = SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Shadow,
        ..Default::default()
    })
    .unwrap();

    let s_old = sig_for_nodes("build-old", &["s1"], 0);
    let s_new = sig_for_nodes("build-new", &["s1"], 0);
    feed_decode_window(&engine, "s1", &s_old, 100.0, 1, 200);
    feed_decode_window(&engine, "s1", &s_new, 110.0, 1, 50);

    // Completion with inverted cached_tokens is dropped and counted.
    engine.ingest(SolverObs::Completion(CompletionObs {
        ts: 120.0,
        instance_id: "s1".into(),
        tenure: 1,
        signature: s_new.clone(),
        prompt_tokens: 512,
        cached_tokens: 600,
        prompt_tokens_incomplete: false,
        finish_ok: true,
        client_gone: false,
        ttft_ms: 400.0,
        fetch_ms: 20.0,
        admission_hold_ms: 5000.0,
        ctx_tokens: 512.0,
    }));

    let snap = engine.snapshot();
    assert_eq!(snap.model_count, 2, "distinct engine_build must never pool");
    assert!(snap.obs_dropped >= 1);

    // Shadow mode evaluates candidates but never proposes a switch.
    let p_cur = Partition::from_groups(vec![group("T1", vec!["s1"], "build-new", 0, 50_000, 100_000)]);
    let cands = generate_candidates(&p_cur, &[], false);
    assert_eq!(cands.len(), 1);
    assert_eq!(cands[0].id, p_cur.id, "P_cur always included even below floor");

    let wl = make_workload(200.0, p_cur, cands, 1, true, false, 0.0);
    let out = engine.tick(&wl);
    assert!(matches!(out.decision, TickDecision::KeepCurrent));
}

#[test]
fn non_finite_tick_timestamp_latches_permanent_fallback() {
    let engine = SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Solver,
        ..Default::default()
    })
    .unwrap();
    let p_cur = Partition::from_groups(vec![group("T1", vec!["s1"], "b1", 0, 200_000, 100_000)]);
    let bad_wl = make_workload(f64::NAN, p_cur.clone(), vec![p_cur.clone()], 1, true, false, 0.0);
    let out = engine.tick(&bad_wl);
    assert!(matches!(out.decision, TickDecision::FallbackLegacy));
    assert!(out.tombstone_required);
    assert!(engine.is_fallback_latched());
    assert_eq!(engine.public_summary().mode, "legacy");
    assert!(!engine.public_summary().healthy);
    assert!(engine.take_tombstone_pending());

    // Remains latched on subsequent healthy ticks.
    let ok_wl = make_workload(10.0, p_cur.clone(), vec![p_cur], 1, true, false, 0.0);
    assert!(matches!(engine.tick(&ok_wl).decision, TickDecision::FallbackLegacy));
}
