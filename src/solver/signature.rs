//! Formation-bound canonical hardware and topology signatures with hard cardinality caps.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::cluster::rdma_topology::{RdmaTopologySnapshot, TopologyOrigin};
use crate::types::RdmaLinkConfig;

pub const MAX_MODEL_ID_LEN: usize = 96;
pub const MAX_ENGINE_BUILD_LEN: usize = 64;
pub const MAX_CHIP_LEN: usize = 32;
pub const MAX_NODE_NAME_LEN: usize = 32;
pub const MAX_GPU_CORES: u32 = 1024;
pub const MAX_MEM_TOTAL_GIB: u32 = 16_384;
pub const MAX_CANONICAL_PERM_NODES: usize = 6;
/// Exact link counts are preserved for `0..=7`; `8` represents the bucket `>= 8`.
pub const EDGE_K_BUCKET_OVERFLOW: u8 = 8;

pub const MAX_UNIT_SIGNATURES: usize = 64;
pub const MAX_EDGE_MODELS: usize = 32;
pub const MAX_AUDIT_BUCKETS: usize = 64;
pub const MAX_MISS_KEYS: usize = 128;
pub const MAX_CANDIDATES_PER_TICK: usize = 64;
pub const DEFAULT_TTL_S: f64 = 7.0 * 86_400.0;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignatureError {
    EmptyModelId,
    InvalidWidth,
    InvalidLeaderIndex,
    MatrixSizeMismatch,
    MatrixNotSymmetric,
    EdgeBucketOutOfRange(u8),
    InvalidGpuCores(u32),
    InvalidMemTotalGib(u32),
    InvalidTopologyForWidth,
    EmptyField(&'static str),
    NonAsciiField(&'static str),
    UnknownBuildTag,
}

impl std::fmt::Display for SignatureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyModelId => write!(f, "model_id is empty after sanitization"),
            Self::InvalidWidth => write!(f, "unit width must be >= 1 and match member count"),
            Self::InvalidLeaderIndex => write!(f, "leader_profile_idx out of bounds"),
            Self::MatrixSizeMismatch => write!(f, "edge matrix shape does not match unit width"),
            Self::MatrixNotSymmetric => write!(f, "edge matrix must be symmetric with zero diagonal"),
            Self::EdgeBucketOutOfRange(k) => write!(f, "canonical_edge_k value {k} exceeds bucket cap {EDGE_K_BUCKET_OVERFLOW}"),
            Self::InvalidGpuCores(c) => write!(f, "gpu_cores {c} exceeds solver cap {MAX_GPU_CORES}"),
            Self::InvalidMemTotalGib(m) => write!(f, "mem_total_gib {m} exceeds solver cap {MAX_MEM_TOTAL_GIB}"),
            Self::InvalidTopologyForWidth => write!(f, "topology class is inconsistent with unit width or edge counts"),
            Self::EmptyField(field) => write!(f, "{field} is empty after sanitization"),
            Self::NonAsciiField(field) => write!(f, "{field} must contain only printable ASCII"),
            Self::UnknownBuildTag => write!(f, "engine_build must not be an unqualified unknown tag"),
        }
    }
}

impl std::error::Error for SignatureError {}

/// Strip non-printable ASCII / control characters, trim, and cap to `max_len` bytes.
pub fn strip_control_chars_ascii(raw: &str, max_len: usize) -> String {
    raw.chars()
        .filter(|c| c.is_ascii() && (0x20..=0x7E).contains(&(*c as u8)))
        .collect::<String>()
        .trim()
        .chars()
        .take(max_len)
        .collect()
}

pub fn is_clean_printable_ascii(s: &str, max_len: usize) -> bool {
    s.len() <= max_len && s.bytes().all(|b| (0x20..=0x7E).contains(&b))
}

/// Bucket an exact RDMA link multiplicity into `0..=7`, with `8` meaning `>= 8`.
fn bucket_edge_k(raw_links: usize) -> u8 {
    raw_links.min(EDGE_K_BUCKET_OVERFLOW as usize) as u8
}

fn fnv1a_32(bytes: &[u8]) -> u32 {
    let mut h: u32 = 0x811c_9dc5;
    for &b in bytes {
        h ^= b as u32;
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

/// Sanitize a node identifier into printable ASCII (`<= MAX_NODE_NAME_LEN`).
/// Appends a deterministic hash suffix whenever stripping or truncation alters the raw bytes
/// so distinct Unicode or overlong hosts never collide on `"unnamed"` or a shared prefix.
pub fn sanitize_solver_node_id(raw: &str) -> String {
    let trimmed = raw.trim();
    let cleaned = strip_control_chars_ascii(trimmed, MAX_NODE_NAME_LEN);
    if !cleaned.is_empty() && cleaned.as_bytes() == trimmed.as_bytes() {
        return cleaned;
    }
    let hash_suffix = format!("_{:08x}", fnv1a_32(trimmed.as_bytes()));
    let prefix_max = MAX_NODE_NAME_LEN.saturating_sub(hash_suffix.len());
    let prefix: String = if cleaned.is_empty() {
        "node".chars().take(prefix_max).collect()
    } else {
        cleaned.chars().take(prefix_max).collect()
    };
    format!("{prefix}{hash_suffix}")
}

fn is_unknown_tag(s: &str) -> bool {
    let lower = s.trim().to_ascii_lowercase();
    lower == "unknown" || lower.starts_with("unknown:")
}

fn is_unqualified_unknown_build(s: &str) -> bool {
    let trimmed = s.trim();
    let lower = trimmed.to_ascii_lowercase();
    lower == "unknown" || (lower.starts_with("unknown:") && trimmed[8..].trim().is_empty())
}

/// Sanitize `engine_build`, mapping missing, bare `"unknown"`, or `"unknown:*"` values to
/// `unknown:<unique_node_id>` (case-insensitive) so unknown builds never pool across hosts.
pub fn sanitize_engine_build(raw: Option<&str>, node_name: &str) -> String {
    let node = sanitize_solver_node_id(node_name);
    if let Some(s) = raw {
        let cleaned = strip_control_chars_ascii(s, MAX_ENGINE_BUILD_LEN);
        if !cleaned.is_empty() && !is_unknown_tag(&cleaned) {
            return cleaned;
        }
    }
    let prefix = "unknown:";
    let rem = MAX_ENGINE_BUILD_LEN.saturating_sub(prefix.len());
    let truncated_node: String = node.chars().take(rem).collect();
    format!("{prefix}{truncated_node}")
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ChipId {
    Known(String),
    Unknown(String),
}

impl ChipId {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Known(s) | Self::Unknown(s) => s.as_str(),
        }
    }

    pub fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown(_))
    }
}

/// Sanitized per-node hardware descriptor used for canonical unit signatures and weak priors.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NodeHwProfile {
    pub chip: ChipId,
    pub gpu_cores: Option<u32>,
    pub mem_total_gib: u32,
    /// Set to the node name whenever chip, gpu_cores, or memory is missing/zero so incomplete
    /// nodes are never pooled together across distinct hosts.
    pub unpooled_node: Option<String>,
}

impl NodeHwProfile {
    pub fn from_raw(
        node_name: &str,
        chip: Option<&str>,
        gpu_cores: Option<u32>,
        mem_total_gib: Option<u32>,
    ) -> Result<Self, SignatureError> {
        let node = sanitize_solver_node_id(node_name);
        if let Some(c) = gpu_cores {
            if c > MAX_GPU_CORES {
                return Err(SignatureError::InvalidGpuCores(c));
            }
        }
        let mem = mem_total_gib.unwrap_or(0);
        if mem > MAX_MEM_TOTAL_GIB {
            return Err(SignatureError::InvalidMemTotalGib(mem));
        }

        let chip_id = match chip.map(|c| strip_control_chars_ascii(c, MAX_CHIP_LEN)) {
            Some(c) if !c.is_empty() && !is_unknown_tag(&c) => {
                ChipId::Known(c)
            }
            _ => ChipId::Unknown(node.clone()),
        };

        let normalized_cores = gpu_cores.filter(|&c| c > 0);
        let unpooled_node = if chip_id.is_unknown() || normalized_cores.is_none() || mem == 0 {
            Some(node)
        } else {
            None
        };

        Ok(Self {
            chip: chip_id,
            gpu_cores: normalized_cores,
            mem_total_gib: mem,
            unpooled_node,
        })
    }

    pub fn validate(&self) -> Result<(), SignatureError> {
        let chip_s = self.chip.as_str();
        if chip_s.is_empty()
            || chip_s.trim() != chip_s
            || !is_clean_printable_ascii(chip_s, MAX_CHIP_LEN)
            || (!self.chip.is_unknown() && is_unknown_tag(chip_s))
        {
            return Err(SignatureError::NonAsciiField("chip"));
        }
        if let Some(c) = self.gpu_cores {
            if c == 0 || c > MAX_GPU_CORES {
                return Err(SignatureError::InvalidGpuCores(c));
            }
        }
        if self.mem_total_gib > MAX_MEM_TOTAL_GIB {
            return Err(SignatureError::InvalidMemTotalGib(self.mem_total_gib));
        }
        if let Some(u) = &self.unpooled_node {
            if u.is_empty() || !is_clean_printable_ascii(u, MAX_NODE_NAME_LEN) {
                return Err(SignatureError::NonAsciiField("unpooled_node"));
            }
        }
        let needs_unpooled = self.chip.is_unknown() || self.gpu_cores.is_none() || self.mem_total_gib == 0;
        if needs_unpooled && self.unpooled_node.is_none() {
            return Err(SignatureError::NonAsciiField("unpooled_node"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TopologyClass {
    SingleNode,
    FullMesh,
    Unknown,
}

/// Classify a group's effective RDMA device matrix from a captured `RdmaTopologySnapshot`.
///
/// Matches `RdmaTopologyStore::missing_mesh_pairs`: empty config snapshots yield `Unknown`.
/// Any missing pair in a multi-node group also fails closed to `Unknown` (non-mesh disabled
/// until engines report `ring_topology: true`).
pub fn classify_topology_snapshot(
    snap: &RdmaTopologySnapshot,
    nodes: &[String],
) -> (TopologyClass, Vec<Vec<u8>>) {
    let n = nodes.len();
    let mut matrix = vec![vec![0u8; n]; n];
    if n <= 1 {
        return (if n == 1 { TopologyClass::SingleNode } else { TopologyClass::Unknown }, matrix);
    }
    if snap.source == TopologyOrigin::Config && snap.links.is_empty() {
        return (TopologyClass::Unknown, matrix);
    }
    let mut all_connected = true;
    for i in 0..n {
        for j in (i + 1)..n {
            let count = RdmaLinkConfig::match_all_for_pair(&snap.links, &nodes[i], &nodes[j]).len();
            let k = bucket_edge_k(count);
            matrix[i][j] = k;
            matrix[j][i] = k;
            if k == 0 {
                all_connected = false;
            }
        }
    }
    let class = if all_connected {
        TopologyClass::FullMesh
    } else {
        TopologyClass::Unknown
    };
    (class, matrix)
}

/// Canonical formation-bound signature identifying a unit layout for learning and lookup.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UnitSignature {
    pub model_id: String,
    pub engine_build: String,
    pub width: u8,
    pub member_profiles: Vec<NodeHwProfile>,
    pub leader_profile_idx: u8,
    pub topology: TopologyClass,
    /// Ordered upper-triangular edge multiplicities (`0..=7`, `8` = `>= 8`) under the canonical
    /// vertex permutation. Never sorted independently of `member_profiles`.
    pub canonical_edge_k: Vec<u8>,
}

impl UnitSignature {
    pub fn canonicalize(
        model_id: &str,
        engine_build: &str,
        leader_idx: usize,
        member_profiles: Vec<NodeHwProfile>,
        topology: TopologyClass,
        edge_matrix: &[Vec<u8>],
    ) -> Result<Self, SignatureError> {
        let model = strip_control_chars_ascii(model_id, MAX_MODEL_ID_LEN);
        if model.is_empty() {
            return Err(SignatureError::EmptyModelId);
        }
        let build = strip_control_chars_ascii(engine_build, MAX_ENGINE_BUILD_LEN);
        if build.is_empty() {
            return Err(SignatureError::EmptyField("engine_build"));
        }
        let n = member_profiles.len();
        if n == 0 || n > u8::MAX as usize {
            return Err(SignatureError::InvalidWidth);
        }
        if leader_idx >= n {
            return Err(SignatureError::InvalidLeaderIndex);
        }
        for p in &member_profiles {
            p.validate()?;
        }
        if edge_matrix.len() != n || edge_matrix.iter().any(|r| r.len() != n) {
            return Err(SignatureError::MatrixSizeMismatch);
        }
        let mut bucketed = vec![vec![0u8; n]; n];
        for i in 0..n {
            if edge_matrix[i][i] != 0 {
                return Err(SignatureError::MatrixNotSymmetric);
            }
            for j in (i + 1)..n {
                if edge_matrix[i][j] != edge_matrix[j][i] {
                    return Err(SignatureError::MatrixNotSymmetric);
                }
                let k = edge_matrix[i][j].min(EDGE_K_BUCKET_OVERFLOW);
                bucketed[i][j] = k;
                bucketed[j][i] = k;
            }
        }

        let (best_profiles, best_leader, best_edges) = if n <= MAX_CANONICAL_PERM_NODES {
            canonicalize_exact_perms(&member_profiles, leader_idx, &bucketed)
        } else {
            canonicalize_degree_fallback(&member_profiles, leader_idx, &bucketed)
        };

        let sig = Self {
            model_id: model,
            engine_build: build,
            width: n as u8,
            member_profiles: best_profiles,
            leader_profile_idx: best_leader as u8,
            topology,
            canonical_edge_k: best_edges,
        };
        sig.validate()?;
        Ok(sig)
    }

    /// Signature for an adopted group without an authoritative formation matrix (`Unknown`).
    pub fn adopted_unknown(
        model_id: &str,
        engine_build: &str,
        leader_idx: usize,
        member_profiles: Vec<NodeHwProfile>,
    ) -> Result<Self, SignatureError> {
        let n = member_profiles.len();
        let zero = vec![vec![0u8; n]; n];
        Self::canonicalize(model_id, engine_build, leader_idx, member_profiles, TopologyClass::Unknown, &zero)
    }

    pub fn validate(&self) -> Result<(), SignatureError> {
        if self.model_id.is_empty()
            || self.model_id.trim() != self.model_id
            || !is_clean_printable_ascii(&self.model_id, MAX_MODEL_ID_LEN)
        {
            return Err(SignatureError::NonAsciiField("model_id"));
        }
        if self.engine_build.is_empty()
            || self.engine_build.trim() != self.engine_build
            || !is_clean_printable_ascii(&self.engine_build, MAX_ENGINE_BUILD_LEN)
        {
            return Err(SignatureError::NonAsciiField("engine_build"));
        }
        if is_unqualified_unknown_build(&self.engine_build) {
            return Err(SignatureError::UnknownBuildTag);
        }
        let n = self.width as usize;
        if n == 0 || self.member_profiles.len() != n {
            return Err(SignatureError::InvalidWidth);
        }
        if self.leader_profile_idx as usize >= n {
            return Err(SignatureError::InvalidLeaderIndex);
        }
        let expected_edges = n.saturating_mul(n.saturating_sub(1)) / 2;
        if self.canonical_edge_k.len() != expected_edges {
            return Err(SignatureError::MatrixSizeMismatch);
        }
        if let Some(&bad) = self.canonical_edge_k.iter().find(|&&k| k > EDGE_K_BUCKET_OVERFLOW) {
            return Err(SignatureError::EdgeBucketOutOfRange(bad));
        }
        for p in &self.member_profiles {
            p.validate()?;
        }
        match self.topology {
            TopologyClass::SingleNode if n != 1 => return Err(SignatureError::InvalidTopologyForWidth),
            TopologyClass::FullMesh if n < 2 || self.canonical_edge_k.contains(&0) => {
                return Err(SignatureError::InvalidTopologyForWidth)
            }
            _ => {}
        }
        Ok(())
    }

    pub fn min_edge_k(&self) -> u8 {
        self.canonical_edge_k.iter().copied().min().unwrap_or(0)
    }

    /// Deterministic FNV-1a 64-bit hash stable across runs and restarts.
    pub fn sig_hash(&self) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        let mix = |h: &mut u64, bytes: &[u8]| {
            for &b in bytes {
                *h ^= b as u64;
                *h = h.wrapping_mul(0x0100_0000_01b3);
            }
        };
        mix(&mut h, self.model_id.as_bytes());
        mix(&mut h, &[0]);
        mix(&mut h, self.engine_build.as_bytes());
        mix(&mut h, &[self.width, self.leader_profile_idx]);
        let topo_b = match self.topology {
            TopologyClass::SingleNode => 1,
            TopologyClass::FullMesh => 2,
            TopologyClass::Unknown => 3,
        };
        mix(&mut h, &[topo_b]);
        for p in &self.member_profiles {
            mix(&mut h, &[if p.chip.is_unknown() { 0 } else { 1 }]);
            mix(&mut h, p.chip.as_str().as_bytes());
            mix(&mut h, &p.gpu_cores.unwrap_or(0).to_le_bytes());
            mix(&mut h, &p.mem_total_gib.to_le_bytes());
            if let Some(u) = &p.unpooled_node {
                mix(&mut h, &[1]);
                mix(&mut h, u.as_bytes());
            } else {
                mix(&mut h, &[0]);
            }
        }
        mix(&mut h, &self.canonical_edge_k);
        h
    }
}

fn upper_tri_under_perm(matrix: &[Vec<u8>], perm: &[usize]) -> Vec<u8> {
    let n = perm.len();
    let mut out = Vec::with_capacity(n * n.saturating_sub(1) / 2);
    for i in 0..n {
        for j in (i + 1)..n {
            out.push(matrix[perm[i]][perm[j]]);
        }
    }
    out
}

fn canonicalize_exact_perms(
    profiles: &[NodeHwProfile],
    leader_idx: usize,
    matrix: &[Vec<u8>],
) -> (Vec<NodeHwProfile>, usize, Vec<u8>) {
    let n = profiles.len();
    let mut perm: Vec<usize> = (0..n).collect();
    let mut c = vec![0usize; n];
    let mut best: Option<(Vec<NodeHwProfile>, usize, Vec<u8>)> = None;

    let mut consider = |p: &[usize]| {
        let cand_profiles: Vec<NodeHwProfile> = p.iter().map(|&idx| profiles[idx].clone()).collect();
        let cand_leader = p.iter().position(|&idx| idx == leader_idx).unwrap_or(0);
        let cand_edges = upper_tri_under_perm(matrix, p);
        let cand = (cand_profiles, cand_leader, cand_edges);
        if best.as_ref().is_none_or(|cur| cand < *cur) {
            best = Some(cand);
        }
    };

    // Heap's algorithm enumerating all N! permutations (N <= 6 => <= 720).
    consider(&perm);
    let mut i = 0;
    while i < n {
        if c[i] < i {
            if i % 2 == 0 {
                perm.swap(0, i);
            } else {
                perm.swap(c[i], i);
            }
            consider(&perm);
            c[i] += 1;
            i = 0;
        } else {
            c[i] = 0;
            i += 1;
        }
    }
    best.unwrap_or_else(|| (profiles.to_vec(), leader_idx, upper_tri_under_perm(matrix, &(0..n).collect::<Vec<_>>())))
}

fn canonicalize_degree_fallback(
    profiles: &[NodeHwProfile],
    leader_idx: usize,
    matrix: &[Vec<u8>],
) -> (Vec<NodeHwProfile>, usize, Vec<u8>) {
    let n = profiles.len();
    let mut perm: Vec<usize> = (0..n).collect();
    perm.sort_by(|&a, &b| {
        let deg_a: u32 = matrix[a].iter().map(|&k| k as u32).sum();
        let deg_b: u32 = matrix[b].iter().map(|&k| k as u32).sum();
        deg_b
            .cmp(&deg_a)
            .then_with(|| profiles[a].cmp(&profiles[b]))
            .then_with(|| (a != leader_idx).cmp(&(b != leader_idx)))
    });
    let cand_profiles: Vec<NodeHwProfile> = perm.iter().map(|&idx| profiles[idx].clone()).collect();
    let cand_leader = perm.iter().position(|&idx| idx == leader_idx).unwrap_or(0);
    let cand_edges = upper_tri_under_perm(matrix, &perm);
    (cand_profiles, cand_leader, cand_edges)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EdgeTransport {
    Rdma,
    Relay,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EdgeKey {
    pub src: String,
    pub dst: String,
    pub transport: EdgeTransport,
}

impl EdgeKey {
    pub fn new(src: &str, dst: &str, transport: EdgeTransport) -> Self {
        Self {
            src: sanitize_solver_node_id(src),
            dst: sanitize_solver_node_id(dst),
            transport,
        }
    }
}

/// Empirical edge KV-transfer model. Tracks actual observed throughput honestly (`k_e_used = 1`
/// while `RdmaTransport` binds only the first matching device pair).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EdgeTransferModel {
    pub k_e_used: u8,
    pub ln_bytes_per_s: f64,
    pub overhead_ms: f64,
    pub obs_count: u64,
    pub last_used_s: f64,
}

impl EdgeTransferModel {
    pub fn cold_prior(transport: EdgeTransport, now_s: f64) -> Self {
        let base_bps: f64 = match transport {
            EdgeTransport::Rdma => 2.5e9,
            EdgeTransport::Relay => 2.5e8,
        };
        let overhead_ms = match transport {
            EdgeTransport::Rdma => 5.0,
            EdgeTransport::Relay => 15.0,
        };
        Self {
            k_e_used: 1,
            ln_bytes_per_s: base_bps.ln(),
            overhead_ms,
            obs_count: 0,
            last_used_s: now_s,
        }
    }

    pub fn predict_transfer_s(&self, bytes: u64) -> f64 {
        let bps = self.ln_bytes_per_s.exp();
        if !bps.is_finite() || bps <= 0.0 || !self.overhead_ms.is_finite() {
            return 0.0;
        }
        (self.overhead_ms.max(0.0) / 1000.0) + (bytes as f64 / bps)
    }

    pub fn update(&mut self, bytes: u64, duration_s: f64, now_s: f64) -> bool {
        if bytes == 0 || !duration_s.is_finite() || duration_s <= 0.0 || duration_s > 300.0 || !now_s.is_finite() {
            return false;
        }
        let eff_s = (duration_s - self.overhead_ms / 1000.0).max(duration_s * 0.25);
        let bps = bytes as f64 / eff_s;
        if !bps.is_finite() || !(1.0e5..=1.0e12).contains(&bps) {
            return false;
        }
        let alpha = if self.obs_count == 0 { 0.5 } else { 0.2 };
        self.ln_bytes_per_s = ((1.0 - alpha) * self.ln_bytes_per_s + alpha * bps.ln())
            .clamp(1.0e5_f64.ln(), 1.0e12_f64.ln());
        self.obs_count = self.obs_count.saturating_add(1);
        self.last_used_s = now_s;
        true
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LruEntry<V> {
    pub value: V,
    pub last_used_s: f64,
    pub seq: u64,
}

/// Deterministic bounded map with hard cardinality cap, TTL expiry, and LRU eviction.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BoundedLruMap<K: Ord, V> {
    entries: BTreeMap<K, LruEntry<V>>,
    cap: usize,
    ttl_s: f64,
    next_seq: u64,
    pub evictions: u64,
}

impl<K: Ord + Clone, V> BoundedLruMap<K, V> {
    pub fn new(cap: usize, ttl_s: f64) -> Self {
        Self {
            entries: BTreeMap::new(),
            cap,
            ttl_s: ttl_s.max(0.0),
            next_seq: 1,
            evictions: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn cap(&self) -> usize {
        self.cap
    }

    pub(super) fn write_and_eviction_counts(&self) -> (u64, u64) {
        (self.next_seq, self.evictions)
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.entries.get(key).map(|e| &e.value)
    }

    pub fn get_live(&self, key: &K, now_s: f64) -> Option<&V> {
        let entry = self.entries.get(key)?;
        if !now_s.is_finite() || !entry.last_used_s.is_finite() || (now_s - entry.last_used_s) > self.ttl_s {
            return None;
        }
        Some(&entry.value)
    }

    pub fn get_mut(&mut self, key: &K, now_s: f64) -> Option<&mut V> {
        if !now_s.is_finite() {
            return None;
        }
        self.evict_expired(now_s);
        let seq = self.next_seq;
        let entry = self.entries.get_mut(key)?;
        self.next_seq = self.next_seq.saturating_add(1);
        entry.last_used_s = now_s;
        entry.seq = seq;
        Some(&mut entry.value)
    }

    pub fn insert(&mut self, key: K, value: V, now_s: f64) {
        if !now_s.is_finite() {
            return;
        }
        self.evict_expired(now_s);
        if self.cap == 0 {
            return;
        }
        if !self.entries.contains_key(&key) {
            while self.entries.len() >= self.cap {
                if !self.evict_lru_one() {
                    break;
                }
            }
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        self.entries.insert(
            key,
            LruEntry {
                value,
                last_used_s: now_s,
                seq,
            },
        );
    }

    pub fn evict_expired(&mut self, now_s: f64) -> usize {
        if !now_s.is_finite() {
            return 0;
        }
        let ttl = self.ttl_s;
        let before = self.entries.len();
        self.entries
            .retain(|_, e| e.last_used_s.is_finite() && (ttl <= 0.0 || (now_s - e.last_used_s) <= ttl));
        let removed = before.saturating_sub(self.entries.len());
        self.evictions = self.evictions.saturating_add(removed as u64);
        removed
    }

    pub fn enforce_limits(&mut self, expected_cap: usize, expected_ttl_s: f64, now_s: f64) {
        self.cap = expected_cap;
        self.ttl_s = expected_ttl_s.max(0.0);
        self.evict_expired(now_s);
        while self.entries.len() > self.cap {
            if !self.evict_lru_one() {
                break;
            }
        }
    }

    pub fn retain<F: FnMut(&K, &V) -> bool>(&mut self, mut f: F) {
        self.entries.retain(|k, e| f(k, &e.value));
    }

    pub fn evict_lru_one(&mut self) -> bool {
        let victim = self
            .entries
            .iter()
            .min_by(|a, b| {
                a.1.last_used_s
                    .total_cmp(&b.1.last_used_s)
                    .then_with(|| a.1.seq.cmp(&b.1.seq))
            })
            .map(|(k, _)| k.clone());
        if let Some(k) = victim {
            self.entries.remove(&k);
            self.evictions = self.evictions.saturating_add(1);
            true
        } else {
            false
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.entries.iter().map(|(k, e)| (k, &e.value))
    }

    /// Entries ordered newest-first by `(last_used_s, seq)` so `.pop()` evicts oldest entries.
    pub fn entries_mru_ordered(&self) -> Vec<(&K, &V)> {
        let mut items: Vec<_> = self.entries.iter().collect();
        items.sort_by(|a, b| {
            b.1.last_used_s
                .total_cmp(&a.1.last_used_s)
                .then_with(|| b.1.seq.cmp(&a.1.seq))
        });
        items.into_iter().map(|(k, e)| (k, &e.value)).collect()
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        self.entries.remove(key).map(|e| e.value)
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::RdmaLinkConfig;

    fn prof(node: &str, chip: Option<&str>, cores: Option<u32>, mem: Option<u32>) -> NodeHwProfile {
        NodeHwProfile::from_raw(node, chip, cores, mem).expect("valid profile")
    }

    #[test]
    fn canonical_permutation_is_isomorphic_and_keeps_edge_order() {
        let p_a = prof("s1", Some("M5 Ultra"), Some(80), Some(512));
        let p_b = prof("s2", Some("M4 Max"), Some(40), Some(128));
        let p_c = prof("s3", Some("M5 Ultra"), Some(80), Some(512));

        // Original order: [p_a, p_b, p_c], leader = 1 (p_b)
        // Edge weights: (a,b)=2, (a,c)=4, (b,c)=1
        let m1 = vec![
            vec![0, 2, 4],
            vec![2, 0, 1],
            vec![4, 1, 0],
        ];
        // Relabeled order: [p_b, p_c, p_a], leader = 0 (p_b)
        let m2 = vec![
            vec![0, 1, 2],
            vec![1, 0, 4],
            vec![2, 4, 0],
        ];

        let s1 = UnitSignature::canonicalize("m", "b1", 1, vec![p_a.clone(), p_b.clone(), p_c.clone()], TopologyClass::FullMesh, &m1).unwrap();
        let s2 = UnitSignature::canonicalize("m", "b1", 0, vec![p_b.clone(), p_c.clone(), p_a.clone()], TopologyClass::FullMesh, &m2).unwrap();
        assert_eq!(s1, s2);
        assert_eq!(s1.sig_hash(), s2.sig_hash());

        // Distinct edge attachments with identical multiset {1, 2, 4} must differ when profiles differ.
        let p_d = prof("s4", Some("M2 Ultra"), Some(60), Some(192));
        let ma = vec![
            vec![0, 2, 4],
            vec![2, 0, 1],
            vec![4, 1, 0],
        ];
        let mb = vec![
            vec![0, 1, 4],
            vec![1, 0, 2],
            vec![4, 2, 0],
        ];
        let sa = UnitSignature::canonicalize("m", "b1", 0, vec![p_a.clone(), p_b.clone(), p_d.clone()], TopologyClass::FullMesh, &ma).unwrap();
        let sb = UnitSignature::canonicalize("m", "b1", 0, vec![p_a, p_b, p_d], TopologyClass::FullMesh, &mb).unwrap();
        assert_ne!(sa.canonical_edge_k, sb.canonical_edge_k);
        assert_ne!(sa, sb);
    }

    #[test]
    fn edge_k_preserves_0_to_7_and_buckets_8_plus() {
        for k in 0..=7 {
            assert_eq!(bucket_edge_k(k), k as u8);
        }
        assert_eq!(bucket_edge_k(8), 8);
        assert_eq!(bucket_edge_k(42), 8);
    }

    #[test]
    fn unknown_topology_and_unpooled_profiles_fail_closed() {
        let snap = RdmaTopologySnapshot {
            links: Vec::new(),
            source: TopologyOrigin::Config,
            discovered_nodes: 0,
        };
        let (cls, _) = classify_topology_snapshot(&snap, &["s1".to_string(), "s2".to_string()]);
        assert_eq!(cls, TopologyClass::Unknown);

        // Partial mesh (missing pair s1-s3) also stays Unknown
        let partial = RdmaTopologySnapshot {
            links: vec![
                RdmaLinkConfig { a: "s1".into(), a_dev: "en0".into(), b: "s2".into(), b_dev: "en0".into(), a_ip: "".into(), b_ip: "".into(), preferred: false },
                RdmaLinkConfig { a: "s2".into(), a_dev: "en1".into(), b: "s3".into(), b_dev: "en0".into(), a_ip: "".into(), b_ip: "".into(), preferred: false },
            ],
            source: TopologyOrigin::Discovered,
            discovered_nodes: 3,
        };
        let (cls2, _) = classify_topology_snapshot(&partial, &["s1".into(), "s2".into(), "s3".into()]);
        assert_eq!(cls2, TopologyClass::Unknown);

        // Missing chip / cores / mem never pool across distinct node names
        let u1 = prof("studio1", None, None, Some(512));
        let u2 = prof("studio2", None, None, Some(512));
        assert_ne!(u1, u2);
        let c1 = prof("studio1", Some("M5 Ultra"), None, Some(512));
        let c2 = prof("studio2", Some("M5 Ultra"), None, Some(512));
        assert_ne!(c1, c2);
        assert_ne!(
            sanitize_engine_build(None, "studio1"),
            sanitize_engine_build(None, "studio2")
        );
        assert_ne!(
            sanitize_engine_build(Some("unknown"), "studio1"),
            sanitize_engine_build(Some("UNKNOWN"), "studio2")
        );
        assert_ne!(
            sanitize_engine_build(Some("unknown:shared"), "studio1"),
            sanitize_engine_build(Some("unknown:shared"), "studio2")
        );
        let n1 = prof("节点一", None, None, None);
        let n2 = prof("节点二", None, None, None);
        assert_ne!(n1, n2);
        let unk_chip = prof("studio1", Some("UNKNOWN:foo"), Some(80), Some(512));
        assert!(unk_chip.chip.is_unknown());
        assert_eq!(
            UnitSignature::canonicalize("m", "UNKNOWN", 0, vec![n1.clone()], TopologyClass::SingleNode, &[vec![0]]),
            Err(SignatureError::UnknownBuildTag)
        );
        assert_eq!(
            UnitSignature::canonicalize("m", "unknown:", 0, vec![n1.clone()], TopologyClass::SingleNode, &[vec![0]]),
            Err(SignatureError::UnknownBuildTag)
        );
        let mut padded = UnitSignature::canonicalize("m", "b1", 0, vec![n1], TopologyClass::SingleNode, &[vec![0]]).unwrap();
        padded.engine_build = " UNKNOWN ".into();
        assert_eq!(padded.validate(), Err(SignatureError::NonAsciiField("engine_build")));
        assert!(NodeHwProfile::from_raw("s1", Some("M5"), Some(1025), Some(512)).is_err());
        assert!(NodeHwProfile::from_raw("s1", Some("M5"), Some(80), Some(16_385)).is_err());
    }

    #[test]
    fn bounded_lru_map_enforces_cap_and_ttl() {
        let mut m: BoundedLruMap<u32, u32> = BoundedLruMap::new(2, 10.0);
        m.insert(1, 10, 1.0);
        m.insert(2, 20, 2.0);
        let _ = m.get_mut(&1, 3.0);
        m.insert(3, 30, 4.0);
        assert_eq!(m.len(), 2);
        assert!(m.get(&2).is_none());
        assert_eq!(m.get(&1), Some(&10));
        assert_eq!(m.get(&3), Some(&30));
        assert_eq!(m.evict_expired(13.5), 1);
        assert!(m.get(&1).is_none());
        assert_eq!(m.get(&3), Some(&30));
        assert!(m.get_live(&3, 20.0).is_none());
        assert!(m.get_mut(&3, 20.0).is_none());
        assert!(m.is_empty());
    }

    #[test]
    fn large_group_fallback_is_deterministic() {
        let mut profs = Vec::new();
        for i in 0..7 {
            profs.push(prof(&format!("s{i}"), Some("M5 Ultra"), Some(80), Some(512)));
        }
        let mut m = vec![vec![1u8; 7]; 7];
        for (i, row) in m.iter_mut().enumerate() {
            row[i] = 0;
        }
        m[0][1] = 2;
        m[1][0] = 2;
        let perm = [3usize, 1, 5, 0, 6, 2, 4];
        let profs2: Vec<NodeHwProfile> = perm.iter().map(|&i| profs[i].clone()).collect();
        let mut m2 = vec![vec![0u8; 7]; 7];
        for i in 0..7 {
            for j in 0..7 {
                m2[i][j] = m[perm[i]][perm[j]];
            }
        }
        let leader2 = perm.iter().position(|&i| i == 0).unwrap();
        let s1 = UnitSignature::canonicalize("m", "b1", 0, profs, TopologyClass::FullMesh, &m).unwrap();
        let s2 = UnitSignature::canonicalize("m", "b1", leader2, profs2, TopologyClass::FullMesh, &m2).unwrap();
        assert_eq!(s1.width, 7);
        assert_eq!(s1.canonical_edge_k.len(), 21);
        assert_eq!(s1, s2);
        assert_eq!(s1.sig_hash(), s2.sig_hash());
    }
}
