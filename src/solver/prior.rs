//! Weak hardware-seeded roofline priors (zero pre-baked model benchmark tables).

use crate::solver::signature::{ChipId, NodeHwProfile, TopologyClass, UnitSignature};

pub const L_REF_TOKENS: f64 = 32_768.0;
/// Batched decode contention: aggregate tok/s roughly doubles from 1 to 8 streams.
const DECODE_SIGMA_EFF: f64 = 0.35;

/// Initial weak prior parameters and diagonal log-space variances for one `UnitSignature`.
#[derive(Debug, Clone, PartialEq)]
pub struct HardwarePrior {
    /// `[ln R_d0, ln sigma_eff, ln kappa_d]`
    pub theta_d: [f64; 3],
    pub var_d: [f64; 3],
    /// `[ln R_p0, ln beta_p]`
    pub theta_p: [f64; 2],
    pub var_p: [f64; 2],
    /// `[logit psi_pd, logit phi_dp]`
    pub theta_m: [f64; 2],
    pub var_m: [f64; 2],
    /// Initial residual prompt startup time (seconds).
    pub t_p0_s: f64,
}

pub(crate) fn logit(p: f64) -> f64 {
    let clamped = p.clamp(0.01, 0.999);
    (clamped / (1.0 - clamped)).ln()
}

/// Coarse hardware bandwidth/compute class extracted from Apple Silicon naming alone.
fn hw_class_factors(profile: &NodeHwProfile) -> (f64, f64) {
    let (gen_mult, tier_bw, tier_compute) = match &profile.chip {
        ChipId::Unknown(_) => (0.7, 1.0, 1.0),
        ChipId::Known(raw) => {
            let s = raw.to_ascii_lowercase();
            let gen = if s.contains("m5") {
                1.35
            } else if s.contains("m4") {
                1.15
            } else if s.contains("m3") {
                1.0
            } else if s.contains("m2") {
                0.85
            } else {
                0.75
            };
            let (bw, comp) = if s.contains("ultra") {
                (2.4, 2.2)
            } else if s.contains("max") {
                (1.4, 1.4)
            } else if s.contains("pro") {
                (0.85, 0.85)
            } else {
                (0.6, 0.6)
            };
            (gen, bw, comp)
        }
    };
    let cores_mult = profile
        .gpu_cores
        .map(|c| (c as f64 / 40.0).clamp(0.35, 3.0))
        .unwrap_or(0.75);
    let mem_mult = if profile.mem_total_gib > 0 {
        (profile.mem_total_gib as f64 / 128.0).powf(0.2).clamp(0.75, 1.5)
    } else {
        0.75
    };
    let bw_score = (gen_mult * tier_bw * mem_mult).clamp(0.3, 6.0);
    let compute_score = (gen_mult * tier_compute * cores_mult).clamp(0.3, 8.0);
    (bw_score, compute_score)
}

fn single_node_decode_prior(profile: &NodeHwProfile) -> f64 {
    let (bw_score, _) = hw_class_factors(profile);
    (18.0 * bw_score).clamp(6.0, 120.0)
}

fn single_node_prefill_prior(profile: &NodeHwProfile) -> f64 {
    let (_, compute_score) = hw_class_factors(profile);
    (320.0 * compute_score).clamp(80.0, 3_000.0)
}

fn comm_efficiency(topology: TopologyClass, min_edge_k: u8) -> f64 {
    if topology != TopologyClass::FullMesh {
        return 0.0;
    }
    match min_edge_k {
        0 => 0.0,
        1 => 0.55,
        2 => 0.75,
        3 => 0.85,
        _ => 0.92,
    }
}

/// Build a weak, wide-variance hardware-seeded roofline prior for `sig`.
///
/// Multi-node priors anchor strictly to the straggler node `min_i R_1(profile_i)` times weak
/// scaling in `(width, min_edge_k)`. Because `engine_build` is part of `UnitSignature`, any
/// build change automatically yields a fresh prior.
pub fn build_prior(sig: &UnitSignature) -> HardwarePrior {
    let straggler_d = sig
        .member_profiles
        .iter()
        .map(single_node_decode_prior)
        .fold(f64::INFINITY, f64::min)
        .max(6.0);
    let straggler_p = sig
        .member_profiles
        .iter()
        .map(single_node_prefill_prior)
        .fold(f64::INFINITY, f64::min)
        .max(80.0);

    let width = sig.width.max(1) as f64;
    let comm = comm_efficiency(sig.topology, sig.min_edge_k());
    let (scale_d, scale_p, sigma_eff_prior, kappa_d_prior) = if sig.width <= 1 {
        (1.0, 1.0, DECODE_SIGMA_EFF, 0.01)
    } else if sig.topology == TopologyClass::FullMesh {
        let extra = width - 1.0;
        let sd = (1.0 + 0.22 * extra * comm).min(width * 0.75);
        let sp = (1.0 + 0.58 * extra * comm).min(width * 0.9);
        (sd, sp, DECODE_SIGMA_EFF, 0.015 + 0.01 * (1.0 - comm))
    } else {
        (1.0, 1.0, DECODE_SIGMA_EFF, 0.03)
    };

    let r_d0 = (straggler_d * scale_d).clamp(1.0, 2_000.0);
    let r_p0 = (straggler_p * scale_p).clamp(10.0, 40_000.0);

    let s_rate = 0.9_f64;
    let s_slope = 0.85_f64;
    let s_mix = 1.0_f64;

    HardwarePrior {
        theta_d: [r_d0.ln(), sigma_eff_prior.ln(), kappa_d_prior.ln()],
        var_d: [s_rate * s_rate, s_slope * s_slope, s_slope * s_slope],
        theta_p: [r_p0.ln(), 0.25_f64.ln()],
        var_p: [s_rate * s_rate, s_slope * s_slope],
        theta_m: [logit(0.25), logit(0.75)],
        var_m: [s_mix * s_mix, s_mix * s_mix],
        t_p0_s: 0.05,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::solver::signature::NodeHwProfile;

    #[test]
    fn prior_anchors_to_straggler_and_has_wide_variance() {
        let fast = NodeHwProfile::from_raw("s1", Some("M5 Ultra"), Some(80), Some(512)).unwrap();
        let slow = NodeHwProfile::from_raw("s2", Some("M2"), Some(10), Some(32)).unwrap();
        let m_one = vec![vec![0, 1], vec![1, 0]];
        let m_zero = vec![vec![0, 0], vec![0, 0]];
        let m_fast_fast = vec![vec![0, 2], vec![2, 0]];

        let sig_het = UnitSignature::canonicalize(
            "any-model",
            "build-a",
            0,
            vec![fast.clone(), slow.clone()],
            TopologyClass::FullMesh,
            &m_one,
        )
        .unwrap();
        let sig_hom = UnitSignature::canonicalize(
            "any-model",
            "build-a",
            0,
            vec![fast.clone(), fast],
            TopologyClass::FullMesh,
            &m_fast_fast,
        )
        .unwrap();
        let sig_unk = UnitSignature::canonicalize(
            "any-model",
            "build-a",
            0,
            vec![slow.clone(), slow],
            TopologyClass::Unknown,
            &m_zero,
        )
        .unwrap();

        let p_het = build_prior(&sig_het);
        let p_hom = build_prior(&sig_hom);
        let p_unk = build_prior(&sig_unk);

        assert!(p_het.theta_d[0] < p_hom.theta_d[0]);
        assert!(p_unk.theta_d[0] <= p_het.theta_d[0]);
        for v in p_het.var_d.into_iter().chain(p_het.var_p).chain(p_het.var_m) {
            let sigma = v.sqrt();
            assert!((0.8..=1.0).contains(&sigma), "sigma_log={sigma}");
        }
    }

    #[test]
    fn mesh_width_and_batch_scaling_match_measured_curves() {
        let node = NodeHwProfile::from_raw("s", Some("M3 Ultra"), Some(80), Some(512)).unwrap();
        let model = |width: usize| {
            let links: Vec<Vec<u8>> = (0..width)
                .map(|a| (0..width).map(|b| if a == b { 0 } else { 4 }).collect())
                .collect();
            let topology = if width == 1 { TopologyClass::SingleNode } else { TopologyClass::FullMesh };
            let sig = UnitSignature::canonicalize(
                "m",
                "b",
                0,
                vec![node.clone(); width],
                topology,
                &links,
            )
            .unwrap();
            crate::solver::model::UnitModel::from_signature(&sig)
        };
        let (tp1, tp2, tp4) = (model(1), model(2), model(4));
        let pf = |m: &crate::solver::model::UnitModel| m.predict_prefill_tps(L_REF_TOKENS, false, None);
        let dec = |m: &crate::solver::model::UnitModel, c| m.predict_decode_tps(c, false, None);

        assert!((1.4..1.6).contains(&(pf(&tp2) / pf(&tp1))));
        assert!((2.4..2.8).contains(&(pf(&tp4) / pf(&tp1))));
        assert!((1.15..1.35).contains(&(dec(&tp2, 1) / dec(&tp1, 1))));
        assert!((1.5..1.75).contains(&(dec(&tp4, 1) / dec(&tp1, 1))));
        for m in [&tp1, &tp2, &tp4] {
            assert!((1.8..2.2).contains(&(dec(m, 8) / dec(m, 1))), "batch 8 about doubles decode");
        }
        assert!(2.0 * dec(&tp2, 8) > dec(&tp4, 8), "two pairs out-decode one quad");
    }

    #[test]
    fn prior_is_independent_of_model_id() {
        let n = NodeHwProfile::from_raw("s1", Some("M5 Ultra"), Some(80), Some(512)).unwrap();
        let z = vec![vec![0]];
        let a = UnitSignature::canonicalize("deepseek-v4", "b1", 0, vec![n.clone()], TopologyClass::SingleNode, &z).unwrap();
        let b = UnitSignature::canonicalize("qwen-9b", "b1", 0, vec![n], TopologyClass::SingleNode, &z).unwrap();
        assert_eq!(build_prior(&a), build_prior(&b));
    }
}
