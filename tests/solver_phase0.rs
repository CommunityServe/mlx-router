//! Integration tests for Phase 0 pure `mlx_router::solver`.

use std::fs;
use std::path::Path;
use std::sync::{mpsc::sync_channel, Arc, Barrier};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use mlx_router::solver::model::{CompletionObs, ObsRejectReason, PollSample, SessionPhase, SessionPoll};
use mlx_router::solver::policy::WaiterSnapshot;
use mlx_router::solver::signature::{
    BoundedLruMap, NodeHwProfile, TopologyClass, UnitSignature, DEFAULT_TTL_S,
};
use mlx_router::solver::sim::{
    generate_candidates, simulate_partition, GroupSpec, Partition, RoutingPolicy, SimJob,
    TransitionParams,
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

fn setups_4node() -> (Partition, Partition, GroupSpec, GroupSpec) {
    let p12 = group("P12", vec!["s1", "s2"], "b1", 2, 200_000, 100_000);
    let p34 = group("P34", vec!["s3", "s4"], "b1", 2, 200_000, 100_000);
    let t1 = group("T1", vec!["s1"], "b1", 0, 200_000, 100_000);
    let t2 = group("T2", vec!["s2"], "b1", 0, 200_000, 100_000);
    let t3 = group("T3", vec!["s3"], "b1", 0, 200_000, 100_000);
    let t4n = group("T4n", vec!["s4"], "b1", 0, 200_000, 100_000);
    let p_tp2 = Partition::from_groups(vec![p12.clone(), p34]);
    let p_tp1 = Partition::from_groups(vec![t1.clone(), t2, t3, t4n]);
    (p_tp2, p_tp1, p12, t1)
}

fn seeded_engine() -> SolverEngine {
    let (p_tp2, p_tp1, p12, t1) = setups_4node();
    let e = SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Solver,
        ..Default::default()
    })
    .unwrap();
    for round in 0..8 {
        let base = 1000.0 + round as f64 * 10.0;
        let _ = e.tick(&make_workload(base, p_tp2.clone(), vec![p_tp1.clone()], 0, true, false, 0.0));
        feed_decode_window(&e, "s1", &t1.signature, base, 1, 120);
        let _ = e.tick(&make_workload(base + 5.0, p_tp2.clone(), vec![p_tp1.clone()], 0, true, false, 0.0));
        feed_decode_window(&e, "s1", &p12.signature, base + 5.0, 2, 150);
    }
    e
}

fn simple_poll(t: f64, tenure: u64, gen: i64, sig: &UnitSignature) -> PollSample {
    PollSample {
        ts: t,
        instance_id: "s1".into(),
        tenure,
        signature: sig.clone(),
        process_start_s: Some(tenure as f64),
        prefill_tokens_total: Some(500.0),
        c_dec: 1,
        c_pre: 0,
        ctx_mean: 4096.0,
        sessions: vec![SessionPoll {
            router_id: Some(format!("id{tenure}")),
            phase: SessionPhase::Decode,
            generated_tokens: gen,
            prefill_done: None,
            context_tokens: 4096,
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

    let mut all_groups = tp1_groups.clone();
    all_groups.extend(tp2_groups.clone());
    all_groups.extend(tp4_groups);
    let cands = generate_candidates(&p_tp2, &all_groups, false);
    assert!(cands.iter().any(|p| p.id == p_tp1.id));
    assert!(cands.iter().any(|p| p.id == p_tp2.id));
    assert!(cands.iter().any(|p| p.id == p_tp4.id));

    for round in 0..8 {
        let base = 1000.0 + round as f64 * 10.0;
        let _ = engine.tick(&make_workload(base, p_tp2.clone(), cands.clone(), 0, false, false, 0.0));
        feed_decode_window(&engine, "s1", &tp1_groups[0].signature, base, 1, 120);
        let _ = engine.tick(&make_workload(base + 5.0, p_tp2.clone(), cands.clone(), 0, false, false, 0.0));
        feed_decode_window(&engine, "s1", &tp2_groups[0].signature, base + 5.0, 2, 150);
    }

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
    let p_old = Partition::from_groups(vec![group("T1", vec!["s1"], "build-old", 0, 200_000, 100_000)]);
    let p_new = Partition::from_groups(vec![group("T1n", vec!["s1"], "build-new", 0, 50_000, 100_000)]);

    let _ = engine.tick(&make_workload(100.0, p_old.clone(), vec![p_new.clone()], 0, true, false, 0.0));
    feed_decode_window(&engine, "s1", &s_old, 100.0, 1, 200);
    let _ = engine.tick(&make_workload(110.0, p_old, vec![p_new.clone()], 0, true, false, 0.0));
    feed_decode_window(&engine, "s1", &s_new, 110.0, 1, 50);

    engine.ingest(SolverObs::Completion(CompletionObs {
        ts: 120.0,
        instance_id: "s1".into(),
        tenure: 1,
        signature: s_new,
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

    let cands = generate_candidates(&p_new, &[], false);
    assert_eq!(cands.len(), 1);
    assert_eq!(cands[0].id, p_new.id);
    let out = engine.tick(&make_workload(200.0, p_new, cands, 1, true, false, 0.0));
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
    let gen = engine.pending_tombstone_gen().expect("tombstone pending");
    assert_eq!(engine.pending_tombstone_gen(), Some(gen));
    engine.ack_tombstone(gen);
    assert_eq!(engine.pending_tombstone_gen(), None);

    let ok_wl = make_workload(10.0, p_cur.clone(), vec![p_cur], 1, true, false, 0.0);
    assert!(matches!(engine.tick(&ok_wl).decision, TickDecision::FallbackLegacy));
}

#[test]
fn clock_authority_and_no_obs_advancement() {
    let (p_tp2, p_tp1, _, t1) = setups_4node();

    let e1 = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
    assert!(!e1.tick(&make_workload(100.0, p_tp2.clone(), vec![p_tp1.clone()], 4, true, false, 0.0)).scores.is_empty());
    e1.ingest(SolverObs::Poll(simple_poll(130.0, 1, 10, &t1.signature)));
    assert!(!e1.tick(&make_workload(101.0, p_tp2.clone(), vec![p_tp1.clone()], 4, true, false, 0.0)).scores.is_empty());

    let e2 = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
    e2.ingest(SolverObs::Poll(simple_poll(4.0e9, 1, 10, &t1.signature)));
    assert!(!e2.tick(&make_workload(1.8e9, p_tp2.clone(), vec![p_tp1.clone()], 4, true, false, 0.0)).scores.is_empty());

    let e3 = seeded_engine();
    let models_before = e3.snapshot().model_count;
    for hop in 1..=20_160u64 {
        e3.ingest(SolverObs::Poll(simple_poll(1075.0 + hop as f64 * 30.0, 1, hop as i64 * 100, &t1.signature)));
    }
    assert_eq!(e3.snapshot().model_count, models_before);

    let e4 = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
    let _ = e4.tick(&make_workload(1999.0, p_tp2.clone(), vec![p_tp1.clone()], 4, true, false, 0.01));
    let mut scored = 0usize;
    for i in 0..60 {
        let now = 2000.0 + i as f64;
        e4.ingest(SolverObs::Poll(simple_poll(now + 0.01, 1, i * 100, &t1.signature)));
        if !e4.tick(&make_workload(now, p_tp2.clone(), vec![p_tp1.clone()], 4, true, false, 0.01)).scores.is_empty() {
            scored += 1;
        }
    }
    assert_eq!(scored, 60);

    let e5 = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
    let mut bad = simple_poll(4_102_444_800.0, 1, 1, &t1.signature);
    bad.sessions.clear();
    e5.ingest(SolverObs::Poll(bad));
    assert!(!e5.tick(&make_workload(2000.0, p_tp2, vec![p_tp1], 4, true, false, 0.0)).scores.is_empty());
}

#[test]
fn allowed_signatures_fails_closed_even_in_legacy_mode() {
    let (p_tp2, p_tp1, _, t1) = setups_4node();
    let e = SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Legacy,
        ..Default::default()
    })
    .unwrap();
    let _ = e.tick(&make_workload(1000.0, p_tp2, vec![p_tp1], 0, true, false, 0.0));
    let mk_comp = |sig: UnitSignature| {
        SolverObs::Completion(CompletionObs {
            ts: 1001.0,
            instance_id: "s1".into(),
            tenure: 1,
            signature: sig,
            prompt_tokens: 1024,
            cached_tokens: 0,
            prompt_tokens_incomplete: false,
            finish_ok: true,
            client_gone: false,
            ttft_ms: 500.0,
            fetch_ms: 10.0,
            admission_hold_ms: 0.0,
            ctx_tokens: 1024.0,
        })
    };
    e.ingest(mk_comp(t1.signature.clone()));
    for i in 0..70 {
        let novel = sig_for_nodes(&format!("novel-{i}"), &["s1"], 0);
        e.ingest(mk_comp(novel));
    }
    let snap = e.snapshot();
    assert_eq!(snap.model_count, 1);
    assert_eq!(snap.reject_counts.get(&ObsRejectReason::UnknownSignature).copied(), Some(70));

    let e2 = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
    let _ = e2.tick(&make_workload(1000.0, Partition::from_groups(vec![t1.clone()]), vec![], 0, true, false, 0.0));
    e2.set_allowed_signatures(std::iter::empty());
    let novel = sig_for_nodes("novel-only", &["s1"], 0);
    e2.ingest(mk_comp(novel));
    assert_eq!(e2.snapshot().model_count, 0);
}

#[test]
fn interrupted_poll_bridge_and_spike_recovery() {
    let (_, _, _, t1) = setups_4node();
    let p_cur = Partition::from_groups(vec![t1.clone()]);

    for mode in ["reserved", "follower", "coverage", "cohort"] {
        let e = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
        for t in [0, 2, 4] {
            let _ = e.tick(&make_workload(t as f64, p_cur.clone(), vec![], 1, true, false, 0.0));
            let mut x = simple_poll(t as f64, 1, 100 * t, &t1.signature);
            if t == 2 {
                match mode {
                    "reserved" => x.is_reserved = true,
                    "follower" => x.is_leader = false,
                    "coverage" => x.router_id_coverage_frac = 0.0,
                    "cohort" => x.sessions[0].router_id = Some("different".into()),
                    _ => {}
                }
            }
            e.ingest(SolverObs::Poll(x));
        }
        assert_eq!(e.snapshot().model_count, 0, "mode={mode} bridged interrupted poll");
    }

    let e = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
    for i in 0..=60 {
        let _ = e.tick(&make_workload(i as f64, p_cur.clone(), vec![], 1, true, false, 0.0));
        let mut x = simple_poll(i as f64, 1, i * 100, &t1.signature);
        if i >= 2 {
            x.prefill_tokens_total = Some(700.0);
        }
        e.ingest(SolverObs::Poll(x));
    }
    assert_eq!(e.snapshot().model_count, 1, "clean pure decode after one prefill spike must recover");

    for mode in ["invalid", "unlisted", "unsafe", "coverage"] {
        let e2 = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
        for i in [0, 2, 3, 4, 6] {
            let t = i as f64;
            let _ = e2.tick(&make_workload(t, p_cur.clone(), vec![], 1, true, false, 0.0));
            let mut x = simple_poll(t, 1, i * 100, &t1.signature);
            if i == 3 {
                match mode {
                    "invalid" => x.signature.engine_build = "unknown".to_string(),
                    "unlisted" => x.signature.engine_build = "b2".to_string(),
                    "unsafe" => x.is_reserved = true,
                    "coverage" => x.router_id_coverage_frac = 1.0e300,
                    _ => {}
                }
            }
            e2.ingest(SolverObs::Poll(x));
        }
        assert_eq!(e2.snapshot().model_count, 0, "mode={mode} crossed interrupted poll at t=3");
    }
}

#[test]
fn set_allowed_signatures_caps_pulls_at_64_and_catches_panic() {
    use std::cell::Cell;
    let (_, _, _, t1) = setups_4node();
    let e = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
    let pulls = Cell::new(0usize);
    e.set_allowed_signatures(std::iter::repeat_with(|| {
        pulls.set(pulls.get() + 1);
        t1.signature.clone()
    }));
    assert_eq!(pulls.get(), 64);

    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        e.set_allowed_signatures(std::iter::once_with(|| -> UnitSignature { panic!("boom") }));
    }));
    assert!(res.is_ok());
    assert!(e.is_fallback_latched());
    assert!(e.pending_tombstone_gen().is_some());

    let mut bad_cur = Partition::from_groups(vec![t1]);
    bad_cur.groups[0].signature.engine_build = " UNKNOWN ".into();
    let e2 = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
    let _ = e2.tick(&make_workload(1.0, bad_cur.clone(), vec![], 1, true, false, 0.0));
    feed_decode_window(&e2, "s1", &bad_cur.groups[0].signature, 1.0, 1, 100);
    assert_eq!(e2.snapshot().model_count, 0);
}

#[test]
fn gap_overflow_and_1ms_ticks_never_fast_fire() {
    let (p_tp2, p_tp1, _, _) = setups_4node();

    let e1 = seeded_engine();
    for sec in 0..=30 {
        let jobs = if sec == 0 { 0 } else if sec == 30 { 4 } else { 129 };
        let out = e1.tick(&make_workload(2000.0 + sec as f64, p_tp2.clone(), vec![p_tp1.clone()], jobs, true, false, 0.0));
        assert!(!matches!(out.decision, TickDecision::Proposed(_)), "post-overflow sec={sec}");
    }

    let e2 = seeded_engine();
    for sec in [0, 30] {
        let jobs = if sec == 0 { 0 } else { 4 };
        let out = e2.tick(&make_workload(2000.0 + sec as f64, p_tp2.clone(), vec![p_tp1.clone()], jobs, true, false, 0.0));
        assert!(!matches!(out.decision, TickDecision::Proposed(_)), "post-gap sec={sec}");
    }

    let e3 = seeded_engine();
    for i in 0..100 {
        let out = e3.tick(&make_workload(2000.0 + i as f64 * 0.001, p_tp2.clone(), vec![p_tp1.clone()], 4, true, false, 0.0));
        assert!(!matches!(out.decision, TickDecision::Proposed(_)), "1ms tick {i}");
    }
}

#[test]
fn reentrant_set_allowed_signatures_and_sum_overflow_latch() {
    let (p_tp2, p_tp1, _, t1) = setups_4node();
    let e = Arc::new(SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap());
    let e_bg = Arc::clone(&e);
    let sig = t1.signature;
    let (tx, rx) = sync_channel(2);
    std::thread::spawn(move || {
        e_bg.set_allowed_signatures(std::iter::once_with(|| {
            tx.send("entered").unwrap();
            let _ = e_bg.is_fallback_latched();
            sig
        }));
        tx.send("returned").unwrap();
    });
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)), Ok("entered"));
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)), Ok("returned"));

    let e_ov = seeded_engine();
    let rev_before = e_ov.snapshot().solver_rev;
    let mut wl = make_workload(2000.0, p_tp2, vec![p_tp1], 4, true, false, 0.0);
    wl.down_drain_s = f64::MAX;
    wl.hold_s = f64::MAX;
    assert!(matches!(e_ov.tick(&wl).decision, TickDecision::FallbackLegacy));
    assert!(e_ov.is_fallback_latched());
    assert_eq!(e_ov.snapshot().solver_rev, rev_before + 1);
    assert!(e_ov.snapshot().last_action.is_none());
}

#[test]
fn release_backoff_blocks_removing_group_but_allows_keeping_it() {
    let (p_tp2, p_tp1, p12, _) = setups_4node();
    let p_partial = Partition::from_groups(vec![
        p12,
        p_tp1.groups[2].clone(),
        p_tp1.groups[3].clone(),
    ]);
    let e = seeded_engine();
    let until = e.record_drain_timeout("P12", 2000.0, 120.0).unwrap();
    assert_eq!(until, 2240.0);

    for sec in 1..30 {
        let out = e.tick(&make_workload(
            2000.0 + sec as f64,
            p_tp2.clone(),
            vec![p_tp1.clone()],
            4,
            true,
            false,
            0.0,
        ));
        assert!(!matches!(out.decision, TickDecision::Proposed(_)), "retry before {until}");
    }

    let mut proposed_keep_p12 = false;
    for sec in 30..60 {
        let out = e.tick(&make_workload(
            2000.0 + sec as f64,
            p_tp2.clone(),
            vec![p_partial.clone()],
            4,
            true,
            false,
            0.0,
        ));
        if let TickDecision::Proposed(act) = out.decision {
            assert!(act.target_groups.contains(&"P12".to_string()));
            proposed_keep_p12 = true;
            break;
        }
    }
    assert!(proposed_keep_p12, "keeping backed-off P12 must stay allowed");

    let e_diff = seeded_engine();
    let _ = e_diff.record_drain_timeout("P12", 2000.0, 120.0).unwrap();
    let p_remapped = Partition::from_groups(vec![
        group("P12", vec!["s1", "s3"], "b1", 2, 200_000, 100_000),
        p_tp1.groups[1].clone(),
        p_tp1.groups[3].clone(),
    ]);
    for sec in 1..30 {
        let out = e_diff.tick(&make_workload(
            2000.0 + sec as f64,
            p_tp2.clone(),
            vec![p_remapped.clone()],
            4,
            true,
            false,
            0.0,
        ));
        assert!(!matches!(out.decision, TickDecision::Proposed(_)), "remapped P12 bypassed backoff");
    }

    for invalid_groups in [
        vec![group("P12", vec!["s1", "s2"], "b1", 2, 200_000, 100_000)],
        vec![
            group("P12", vec!["s1", "s2"], "b1", 2, 200_000, 100_000),
            group("P34", vec!["s3", "s4"], "b1", 2, 200_000, 100_000),
            p_tp1.groups[0].clone(),
        ],
        vec![
            group("P12", vec!["s1", "s2"], "b1", 2, 0, 100_000),
            group("P34", vec!["s3", "s4"], "b1", 2, 200_000, 100_000),
        ],
    ] {
        let e_inv = SolverEngine::new(SolverConfig { policy: SolverPolicy::Solver, ..Default::default() }).unwrap();
        let out = e_inv.tick(&make_workload(1.0, p_tp1.clone(), vec![Partition::from_groups(invalid_groups)], 0, true, false, 0.0));
        assert_eq!(out.scores.len(), 1);
    }
}

#[test]
fn calm_blocks_step_up_after_step_down_past_min_dwell() {
    let (p_tp2, p_tp1, _, _) = setups_4node();
    let e = seeded_engine();
    let mut switched_down_at = None;
    for sec in 0..30usize {
        let out = e.tick(&make_workload(
            2000.0 + sec as f64,
            p_tp2.clone(),
            vec![p_tp1.clone()],
            4,
            true,
            false,
            0.0,
        ));
        if matches!(out.decision, TickDecision::Proposed(_)) {
            switched_down_at = Some(2000.0 + sec as f64);
            break;
        }
    }
    let t0 = switched_down_at.expect("step down fired");
    for sec in 1..100usize {
        let out = e.tick(&make_workload(
            t0 + sec as f64,
            p_tp1.clone(),
            vec![p_tp2.clone()],
            0,
            true,
            false,
            0.0,
        ));
        assert!(!matches!(out.decision, TickDecision::Proposed(_)), "step-up violated calm at +{sec}s");
    }
}

#[test]
fn unknown_multi_node_blocked_on_tick_and_retained_as_p_cur() {
    let mut merged = group("P12", vec!["s1", "s2"], "b1", 2, 200_000, 100_000);
    merged.signature =
        UnitSignature::adopted_unknown("test-model", "b1", 0, merged.signature.member_profiles.clone())
            .unwrap();
    let cur = Partition::from_groups(vec![
        group("T1", vec!["s1"], "b1", 0, 200_000, 100_000),
        group("T2", vec!["s2"], "b1", 0, 200_000, 100_000),
    ]);
    let bad_target = Partition::from_groups(vec![merged.clone()]);
    let e = SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Solver,
        ..Default::default()
    })
    .unwrap();
    for k in 0..8 {
        let _ = e.tick(&make_workload(k as f64 * 10.0, cur.clone(), vec![bad_target.clone()], 0, true, false, 0.0));
        feed_decode_window(&e, "s1", &merged.signature, k as f64 * 10.0, 1, 300);
    }
    for sec in 100..150 {
        let out = e.tick(&make_workload(sec as f64, cur.clone(), vec![bad_target.clone()], 1, true, false, 0.0));
        assert!(!matches!(out.decision, TickDecision::Proposed(_)));
    }
    let out_as_cur = e.tick(&make_workload(160.0, bad_target, vec![], 1, true, false, 0.0));
    assert_eq!(out_as_cur.scores.len(), 1);
    assert_eq!(out_as_cur.scores[0].0, "P12");
}

#[test]
fn repeated_timestamps_and_post_skew_ticks_do_not_credit_bucket() {
    let (p_tp2, p_tp1, _, _) = setups_4node();
    let e = seeded_engine();
    let wl = make_workload(2000.0, p_tp2.clone(), vec![p_tp1.clone()], 4, true, false, 0.0);
    for _ in 0..100 {
        assert!(!matches!(e.tick(&wl).decision, TickDecision::Proposed(_)));
    }

    let e2 = seeded_engine();
    for sec in 0..=30 {
        let skew = if sec == 0 || sec == 30 { 0.0 } else { 1.5 };
        let dec = if sec == 30 { 4 } else { 0 };
        let out = e2.tick(&make_workload(
            2000.0 + sec as f64,
            p_tp2.clone(),
            vec![p_tp1.clone()],
            dec,
            true,
            false,
            skew,
        ));
        assert!(!matches!(out.decision, TickDecision::Proposed(_)), "sec={sec}");
    }
}

#[test]
fn square_waves_1hz_all_periods_stay_at_most_2_switches_per_hour() {
    let (p_tp2, p_tp1, _, _) = setups_4node();
    for period in [5usize, 15, 120, 300] {
        let e = seeded_engine();
        let mut cur = p_tp2.clone();
        let mut count = 0u64;
        for sec in 0..3600usize {
            let dec = if (sec / period) % 2 == 0 { 4 } else { 0 };
            let mut wl = make_workload(
                2000.0 + sec as f64,
                cur.clone(),
                vec![p_tp2.clone(), p_tp1.clone()],
                dec,
                true,
                false,
                0.0,
            );
            wl.current_tenure = 1 + count;
            if let TickDecision::Proposed(a) = e.tick(&wl).decision {
                cur = if a.target_groups.len() == 4 {
                    p_tp1.clone()
                } else {
                    p_tp2.clone()
                };
                count += 1;
            }
        }
        assert!(count <= 2, "period={period} produced {count} switches/hr");
    }
}

#[test]
fn stale_models_expire_on_tick_after_7d() {
    let (p_tp2, p_tp1, _, _) = setups_4node();
    let e = seeded_engine();
    let wl_fresh = make_workload(2000.0, p_tp2.clone(), vec![p_tp1.clone()], 4, true, false, 0.0);
    let _ = e.tick(&wl_fresh);
    assert_eq!(e.snapshot().model_count, 2);

    let wl_stale = make_workload(1_000_000.0, p_tp2, vec![p_tp1], 4, true, false, 0.0);
    let a = e.tick(&wl_stale);
    let b = SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Solver,
        ..Default::default()
    })
    .unwrap()
    .tick(&wl_stale);
    assert_eq!(e.snapshot().model_count, 0);
    assert!((a.scores[1].1.total_s - b.scores[1].1.total_s).abs() < 1e-9);
}

#[test]
fn overflow_10000_jobs_returns_keep_current_and_ts_1e15_rejected() {
    let (p_tp2, p_tp1, _, t1) = setups_4node();
    let e = seeded_engine();
    let mut wl = make_workload(2000.0, p_tp2.clone(), vec![p_tp1.clone()], 10_000, true, false, 0.0);
    let out = e.tick(&wl);
    assert!(matches!(out.decision, TickDecision::KeepCurrent));
    assert_eq!(e.snapshot().sim_overflow_drops, 1);

    let models_before = e.snapshot().model_count;
    let dropped_before = e.snapshot().obs_dropped;
    for i in 0..80 {
        let novel = sig_for_nodes(&format!("novel-{i}"), &["s1"], 0);
        feed_decode_window(&e, "s1", &novel, 2005.0 + i as f64 * 10.0, 1, 50);
    }
    assert_eq!(e.snapshot().model_count, models_before);
    assert!(e.snapshot().obs_dropped > dropped_before);

    let dropped_pre_ts = e.snapshot().obs_dropped;
    e.ingest(SolverObs::Poll(simple_poll(1.0e15, 1, 1, &t1.signature)));
    assert_eq!(e.snapshot().obs_dropped, dropped_pre_ts + 1);
    wl.jobs.truncate(4);
    wl.now_s = 2006.0;
    assert_eq!(e.snapshot().model_count, models_before);
    assert!(e.tick(&wl).scores.len() >= 2);
}

#[test]
fn concurrent_ingest_snapshot_counters_never_regress() {
    let (p_tp2, p_tp1, _, t1) = setups_4node();
    let e = Arc::new(SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Solver,
        ..Default::default()
    })
    .unwrap());
    let _ = e.tick(&make_workload(1.0, p_tp2, vec![p_tp1], 0, true, false, 0.0));
    let stop = Arc::new(AtomicBool::new(false));
    std::thread::scope(|s| {
        let watch = s.spawn(|| {
            let mut prev = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let cur = e.snapshot().obs_dropped;
                if cur < prev {
                    return Some((prev, cur));
                }
                prev = cur;
            }
            None
        });
        let b = Arc::new(Barrier::new(8));
        let mut writers = Vec::new();
        for i in 0..8 {
            let e = Arc::clone(&e);
            let b = Arc::clone(&b);
            let sig = t1.signature.clone();
            writers.push(s.spawn(move || {
                let mut sample = simple_poll(1.0, 1, 1, &sig);
                sample.instance_id = format!("s{i}");
                b.wait();
                for _ in 0..500 {
                    e.ingest(SolverObs::Poll(sample.clone()));
                }
            }));
        }
        for w in writers {
            w.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        assert_eq!(watch.join().unwrap(), None);
    });
}

#[test]
fn same_name_conflicting_group_rejected_above_floor_without_backoff() {
    let (p_tp2, p_tp1, _, _) = setups_4node();
    for (mode, expected_valid, expected_generated) in [
        ("control", true, 2usize),
        ("matrix", false, 1),
        ("build", false, 1),
        ("leader", false, 1),
    ] {
        let mut keep = p_tp2.groups[0].clone();
        assert_eq!(keep.room_mib, 200_000);
        assert_eq!(keep.floor_mib, 100_000);
        match mode {
            "matrix" => keep.signature.canonical_edge_k[0] = 4,
            "build" => keep.signature.engine_build = "b2".to_string(),
            "leader" => keep.leader = "s2".to_string(),
            _ => {}
        }
        let target = Partition::from_groups(vec![
            keep,
            p_tp1.groups[2].clone(),
            p_tp1.groups[3].clone(),
        ]);
        let valid = mlx_router::solver::sim::is_valid_new_partition(&p_tp2, &target);
        let generated = generate_candidates(&p_tp2, &target.groups, true).len();
        assert_eq!(valid, expected_valid, "mode={mode}");
        assert_eq!(generated, expected_generated, "mode={mode}");

        let engine = seeded_engine();
        let mut proposed = None;
        for sec in 2001..=2030 {
            let out = engine.tick(&make_workload(
                sec as f64,
                p_tp2.clone(),
                vec![target.clone()],
                1,
                true,
                false,
                0.0,
            ));
            if let TickDecision::Proposed(act) = out.decision {
                proposed = Some(act);
                break;
            }
        }
        assert!(proposed.is_none(), "mode={mode} proposed={proposed:?}");
    }
}

#[test]
fn partial_timeout_outcome_validates_against_current_and_blocks_conflicts() {
    let (p_tp2, p_tp1, _, _) = setups_4node();
    let valid_partial = Partition::from_groups(vec![
        p_tp2.groups[0].clone(),
        p_tp1.groups[2].clone(),
        p_tp1.groups[3].clone(),
    ]);
    let mut bad_p12 = p_tp2.groups[0].clone();
    bad_p12.signature.canonical_edge_k[0] = 4;
    let bad_partial = Partition::from_groups(vec![
        bad_p12,
        p_tp1.groups[2].clone(),
        p_tp1.groups[3].clone(),
    ]);

    let mut bad_cand_p34 = p_tp2.groups[1].clone();
    bad_cand_p34.signature.canonical_edge_k[0] = 4;
    let tp1_cur = p_tp1.clone();
    let tp2_cand = p_tp2.clone();
    let cross_conflict_partial = Partition::from_groups(vec![
        p_tp1.groups[0].clone(),
        p_tp1.groups[1].clone(),
        bad_cand_p34,
    ]);

    let jobs = vec![SimJob {
        id: 0,
        sticky_key: None,
        home_group: None,
        arrival_s: 0.0,
        prefill_remaining: 0.0,
        decode_remaining: 4_000.0,
        ctx_tokens: 4_096.0,
        kv_bytes: 0,
        is_active: false,
    }];
    let models = BoundedLruMap::new(16, DEFAULT_TTL_S);
    let edges = BoundedLruMap::new(16, DEFAULT_TTL_S);
    let transition = TransitionParams {
        p_timeout: 0.9,
        ..Default::default()
    };

    let valid_sc = simulate_partition(
        &p_tp2,
        &p_tp1,
        &jobs,
        30.0,
        &models,
        &edges,
        RoutingPolicy::ActualLegacyRouter,
        &transition,
        Some(&valid_partial),
    );
    assert!(valid_sc.partial_timeout_simulated);

    let mut renamed_p12 = p_tp2.groups[0].clone();
    renamed_p12.name = "another_name".to_string();
    renamed_p12.signature.canonical_edge_k[0] = 4;
    let renamed_partial = Partition::from_groups(vec![
        renamed_p12,
        p_tp1.groups[2].clone(),
        p_tp1.groups[3].clone(),
    ]);
    let unrelated_t4 = Partition::from_groups(vec![group(
        "T4",
        vec!["s1", "s2", "s3", "s4"],
        "b1",
        2,
        200_000,
        100_000,
    )]);

    for (label, partial) in [
        ("conflict", bad_partial.clone()),
        ("renamed", renamed_partial.clone()),
        ("unrelated_t4", unrelated_t4.clone()),
    ] {
        let sc = simulate_partition(
            &p_tp2,
            &p_tp1,
            &jobs,
            30.0,
            &models,
            &edges,
            RoutingPolicy::ActualLegacyRouter,
            &transition,
            Some(&partial),
        );
        assert!(!sc.partial_timeout_simulated, "label={label}");
    }

    let cross_sc = simulate_partition(
        &tp1_cur,
        &tp2_cand,
        &jobs,
        30.0,
        &models,
        &edges,
        RoutingPolicy::ActualLegacyRouter,
        &transition,
        Some(&cross_conflict_partial),
    );
    assert!(!cross_sc.partial_timeout_simulated);

    for (label, partial, p_timeout, expect_scores) in [
        ("valid_0.9", valid_partial, 0.9, true),
        ("conflict_0.9", bad_partial.clone(), 0.9, false),
        ("conflict_1.0", bad_partial, 1.0, false),
        ("renamed_0.9", renamed_partial, 0.9, false),
        ("unrelated_t4_0.9", unrelated_t4, 0.9, false),
    ] {
        let engine = seeded_engine();
        for sec in 2001..=2030 {
            let mut wl = make_workload(
                sec as f64,
                p_tp2.clone(),
                vec![p_tp1.clone()],
                1,
                true,
                false,
                0.0,
            );
            wl.transition.p_timeout = p_timeout;
            wl.partial_timeout_partition = Some(partial.clone());
            let out = engine.tick(&wl);
            assert!(
                !matches!(out.decision, TickDecision::Proposed(_)),
                "label={label} sec={sec} proposed={:?}",
                out.decision
            );
            if expect_scores {
                assert_eq!(out.scores.len(), 2, "label={label}");
                assert!(out.scores[1].1.partial_timeout_simulated, "label={label}");
            } else {
                assert!(out.scores.is_empty(), "label={label}");
            }
        }
    }

    // Tick-level target conflict: p_cur is four singles, target is P12+P34, partial has P34 edge 4.
    let engine = seeded_engine();
    for sec in 2001..=2030 {
        let mut wl = make_workload(
            sec as f64,
            tp1_cur.clone(),
            vec![tp2_cand.clone()],
            0,
            true,
            false,
            0.0,
        );
        wl.transition.p_timeout = 0.9;
        wl.partial_timeout_partition = Some(cross_conflict_partial.clone());
        let out = engine.tick(&wl);
        assert!(matches!(out.decision, TickDecision::KeepCurrent), "sec={sec}");
        assert!(out.scores.is_empty(), "sec={sec}");
    }
}

#[test]
fn rejected_candidate_signatures_do_not_authorize_learning() {
    let (p_tp2, p_tp1, _, t1) = setups_4node();
    let mut bad_p12 = p_tp2.groups[0].clone();
    bad_p12.signature.canonical_edge_k[0] = 4;
    let rejected_sig = bad_p12.signature.clone();
    let rejected_cand = Partition::from_groups(vec![
        bad_p12,
        p_tp1.groups[2].clone(),
        p_tp1.groups[3].clone(),
    ]);

    // Rejected candidate alone: polls for the conflicting signature must fail with UnknownSignature.
    let e_only = SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Solver,
        ..Default::default()
    })
    .unwrap();
    let out = e_only.tick(&make_workload(
        1.0,
        p_tp2.clone(),
        vec![rejected_cand.clone()],
        1,
        true,
        false,
        0.0,
    ));
    assert_eq!(out.scores.len(), 1);
    for ts in 1..=5 {
        e_only.ingest(SolverObs::Poll(simple_poll(ts as f64, 1, 1, &rejected_sig)));
    }
    let snap = e_only.snapshot();
    assert_eq!(
        snap.reject_counts.get(&ObsRejectReason::UnknownSignature).copied(),
        Some(5)
    );
    assert_eq!(snap.model_count, 0);

    // Alongside an eligible candidate: rejected stays blocked, current and eligible learn.
    let e_mixed = SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Solver,
        ..Default::default()
    })
    .unwrap();
    let out_mixed = e_mixed.tick(&make_workload(
        1.0,
        p_tp2.clone(),
        vec![rejected_cand.clone(), p_tp1.clone()],
        1,
        true,
        false,
        0.0,
    ));
    assert_eq!(out_mixed.scores.len(), 2);
    for ts in 1..=5 {
        e_mixed.ingest(SolverObs::Poll(simple_poll(ts as f64, 1, 1, &rejected_sig)));
    }
    assert_eq!(
        e_mixed
            .snapshot()
            .reject_counts
            .get(&ObsRejectReason::UnknownSignature)
            .copied(),
        Some(5)
    );
    assert_eq!(e_mixed.snapshot().model_count, 0);

    let current_sig = p_tp2.groups[0].signature.clone();
    feed_decode_window(&e_mixed, "s1", &current_sig, 10.0, 1, 200);
    feed_decode_window(&e_mixed, "s1", &t1.signature, 20.0, 1, 120);
    assert_eq!(e_mixed.snapshot().model_count, 2);

    // 64 invalid copies prepended before valid p_tp1: both score and t1 is registered.
    let mut padded = vec![rejected_cand; 64];
    padded.push(p_tp1.clone());
    let e_padded = SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Solver,
        ..Default::default()
    })
    .unwrap();
    let out_padded = e_padded.tick(&make_workload(
        1.0,
        p_tp2.clone(),
        padded,
        1,
        true,
        false,
        0.0,
    ));
    assert_eq!(out_padded.scores.len(), 2);
    feed_decode_window(&e_padded, "s1", &t1.signature, 2.0, 1, 120);
    assert_eq!(e_padded.snapshot().model_count, 1);

    // 63 valid alternatives plus a 64th distinct build: the 64th is excluded from both scoring and learning.
    let mut valid_cands: Vec<Partition> = (0..63)
        .map(|i| {
            let mut g0 = p_tp1.groups[0].clone();
            g0.name = format!("A{i}");
            Partition::from_groups(vec![
                g0,
                p_tp1.groups[1].clone(),
                p_tp1.groups[2].clone(),
                p_tp1.groups[3].clone(),
            ])
        })
        .collect();
    let mut extra_g0 = group("E64", vec!["s1"], "b_extra", 0, 200_000, 100_000);
    extra_g0.signature.engine_build = "b_extra".to_string();
    let extra_sig = extra_g0.signature.clone();
    valid_cands.push(Partition::from_groups(vec![
        extra_g0,
        p_tp1.groups[1].clone(),
        p_tp1.groups[2].clone(),
        p_tp1.groups[3].clone(),
    ]));
    let e_cap = SolverEngine::new(SolverConfig {
        policy: SolverPolicy::Solver,
        ..Default::default()
    })
    .unwrap();
    let out_cap = e_cap.tick(&make_workload(
        1.0,
        p_tp2,
        valid_cands,
        1,
        true,
        false,
        0.0,
    ));
    assert_eq!(out_cap.scores.len(), 64);
    assert!(!out_cap.scores.iter().any(|(id, _)| id.contains("E64")));
    for ts in 1..=5 {
        e_cap.ingest(SolverObs::Poll(simple_poll(ts as f64, 1, 1, &extra_sig)));
    }
    assert_eq!(
        e_cap
            .snapshot()
            .reject_counts
            .get(&ObsRejectReason::UnknownSignature)
            .copied(),
        Some(5)
    );
    assert_eq!(e_cap.snapshot().model_count, 0);
}

#[test]
fn rollback_rejected_action_restores_switch_budget_and_dwell() {
    let p_tp2 = Partition::from_groups(vec![
        group("P12", vec!["s1", "s2"], "b1", 2, 200_000, 100_000),
        group("P34", vec!["s3", "s4"], "b1", 2, 200_000, 100_000),
    ]);
    let p_tp1 = Partition::from_groups(vec![
        group("S1", vec!["s1"], "b1", 0, 200_000, 100_000),
        group("S2", vec!["s2"], "b1", 0, 200_000, 100_000),
        group("S3", vec!["s3"], "b1", 0, 200_000, 100_000),
        group("S4", vec!["s4"], "b1", 0, 200_000, 100_000),
    ]);
    let engine = seeded_engine();

    let mut ts = 1000.0;
    let mut rejected = 0usize;
    while rejected < 3 && ts < 1200.0 {
        let wl = make_workload(ts, p_tp2.clone(), vec![p_tp1.clone()], 4, true, false, 0.0);
        if let TickDecision::Proposed(act) = engine.tick(&wl).decision {
            assert!(engine.rollback_rejected_action(act.id));
            assert!(!engine.rollback_rejected_action(act.id), "second rollback must be a no-op");
            rejected += 1;
        }
        ts += 1.0;
    }
    assert_eq!(rejected, 3, "must still propose after 2 rejected proposals (2/hr cap not burned)");

    // Wrong-ID rollback must be a no-op; rolling back a proposal restores dwell, calm_until_s, and last_action.
    let mut last_stepdown_ts = None;
    let mut next_act = None;
    let mut step_ts = ts;
    for _ in 0..30 {
        let wl = make_workload(step_ts, p_tp2.clone(), vec![p_tp1.clone()], 4, true, false, 0.0);
        if let TickDecision::Proposed(act) = engine.tick(&wl).decision {
            last_stepdown_ts = Some(step_ts);
            next_act = Some(act);
            break;
        }
        step_ts += 1.0;
    }
    let act4 = next_act.expect("expected 4th proposal after 3 rollbacks");
    assert!(!engine.rollback_rejected_action(act4.id + 999), "wrong ID must not rollback");
    assert_eq!(engine.snapshot().last_action.as_ref().map(|a| a.id), Some(act4.id));
    assert!(engine.rollback_rejected_action(act4.id));
    assert!(engine.snapshot().last_action.is_none(), "last_action must restore to None");

    // Next proposal must fire strictly before min_dwell_s (30 s) and calm_s after the rolled-back StepDown.
    let rolled_ts = last_stepdown_ts.unwrap();
    let mut before_dwell = false;
    for delta in 1..25 {
        let wl = make_workload(
            rolled_ts + delta as f64,
            p_tp2.clone(),
            vec![p_tp1.clone()],
            4,
            true,
            false,
            0.0,
        );
        if let TickDecision::Proposed(act) = engine.tick(&wl).decision {
            assert_eq!(engine.snapshot().last_action.as_ref().map(|a| a.id), Some(act.id));
            before_dwell = true;
            break;
        }
    }
    assert!(before_dwell, "expected proposal strictly before 30s min_dwell_s after rollback");

    // Verify StepDown rollback restores calm_until_s (allows immediate StepUp before calm_s elapses).
    let mut st = mlx_router::solver::SolverState::new(SolverConfig {
        policy: SolverPolicy::Solver,
        ..Default::default()
    })
    .unwrap();
    st.calm_until_s = Some(500.0);
    st.last_switch_s = Some(400.0);
    st.demand_switch_times.push_back(400.0);
    st.demand_switch_times.push_back(1000.0);
    st.last_switch_s = Some(1000.0);
    st.calm_until_s = Some(1120.0);
    st.pending_proposal_prev = Some(mlx_router::solver::PendingProposalPrev {
        action_id: 7,
        pushed_ts: 1000.0,
        prev_last_switch_s: Some(400.0),
        prev_calm_until_s: Some(500.0),
        new_calm_until_s: Some(1120.0),
        prev_last_action: None,
    });
    st.last_action = Some(mlx_router::solver::policy::SolverAction {
        id: 7,
        target_groups: vec!["P12".into()],
        manual_epoch: 0,
        base_tenure: 0,
        expected_tenure: 0,
        base_jobs: 1,
        solver_rev: 1,
        created_at_s: 1000.0,
        drain_ceiling_s: 90.0,
    });
    assert!(!st.rollback_rejected_action(999));
    assert_eq!(st.calm_until_s, Some(1120.0));
    assert!(st.rollback_rejected_action(7));
    assert_eq!(st.calm_until_s, Some(500.0));
    assert_eq!(st.last_switch_s, Some(400.0));
    assert_eq!(st.demand_switch_times.len(), 1);
    assert_eq!(st.demand_switch_times[0], 400.0);
    assert!(st.last_action.is_none());
}
