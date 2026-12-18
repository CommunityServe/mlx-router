//! Live Thunderbolt 5 RDMA topology store populated from agent `ioreg` + `ibv_devinfo` reports.
//!
//! Each node's agent reports per-port `(dev, local_uuid, remote_uuid, state, ipv4)` where
//! `local_uuid` is the controller's `IOThunderboltLocalNode` Domain UUID (`GID[0]`) and
//! `remote_uuid` is the connected peer's `IOThunderboltXDomainLink` Domain UUID. Two ports on
//! distinct fresh nodes form a verified physical link iff their UUIDs match reciprocally:
//! `A.remote_uuid == B.local_uuid && B.remote_uuid == A.local_uuid`.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, RwLock};

use serde_json::{json, Value};

use crate::types::{unix_now_s, RdmaLinkConfig, RdmaPortTopology};

/// Default staleness window for agent topology reports.
pub const DEFAULT_TOPOLOGY_TTL_S: f64 = 60.0;

pub type Clock = Arc<dyn Fn() -> f64 + Send + Sync>;

#[derive(Debug, Clone)]
struct NodeTopologyReport {
    ports: Vec<RdmaPortTopology>,
    seen_at: f64,
}

/// Resolved snapshot of the cluster's active RDMA topology.
#[derive(Debug, Clone, PartialEq)]
pub struct RdmaTopologySnapshot {
    pub links: Vec<RdmaLinkConfig>,
    pub source: &'static str,
    pub discovered_nodes: usize,
}

impl RdmaTopologySnapshot {
    pub fn link_pairs(&self) -> Vec<(String, String)> {
        self.links
            .iter()
            .map(|l| (l.a.clone(), l.b.clone()))
            .collect()
    }

    pub fn link_specs_json(&self) -> Vec<Value> {
        self.links
            .iter()
            .map(|l| {
                let mut obj = serde_json::Map::new();
                obj.insert("a".into(), json!(l.a));
                obj.insert("a_dev".into(), json!(l.a_dev));
                obj.insert("b".into(), json!(l.b));
                obj.insert("b_dev".into(), json!(l.b_dev));
                obj.insert("preferred".into(), json!(l.preferred));
                if !l.a_ip.is_empty() {
                    obj.insert("a_ip".into(), json!(l.a_ip));
                }
                if !l.b_ip.is_empty() {
                    obj.insert("b_ip".into(), json!(l.b_ip));
                }
                Value::Object(obj)
            })
            .collect()
    }
}

/// Shared live RDMA topology registry updated by `/ingest` and read by `SwitchController`,
/// `RdmaTransport`, and `/api/dashboard`.
pub struct RdmaTopologyStore {
    configured: Vec<RdmaLinkConfig>,
    ttl_s: f64,
    clock: Clock,
    reports: RwLock<BTreeMap<String, NodeTopologyReport>>,
}

impl RdmaTopologyStore {
    pub fn new(configured: Vec<RdmaLinkConfig>) -> Self {
        Self::with_clock_and_ttl(configured, Arc::new(unix_now_s), DEFAULT_TOPOLOGY_TTL_S)
    }

    pub fn with_clock_and_ttl(configured: Vec<RdmaLinkConfig>, clock: Clock, ttl_s: f64) -> Self {
        Self {
            configured,
            ttl_s: ttl_s.max(1.0),
            clock,
            reports: RwLock::new(BTreeMap::new()),
        }
    }

    /// Record the latest hardware port list from one node's agent.
    pub fn update_node(&self, node: &str, ports: Vec<RdmaPortTopology>) {
        let now = (self.clock)();
        let mut guard = self.reports.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(
            node.to_string(),
            NodeTopologyReport {
                ports,
                seen_at: now,
            },
        );
    }

    /// Compute the effective RDMA links now: live hardware discovery once at least 2 fresh nodes
    /// have reported `rdma_topology`, falling back to static config before discovery warms up.
    pub fn snapshot(&self) -> RdmaTopologySnapshot {
        let now = (self.clock)();
        let guard = self.reports.read().unwrap_or_else(|e| e.into_inner());
        let fresh: Vec<(&String, &Vec<RdmaPortTopology>)> = guard
            .iter()
            .filter(|(_, rep)| now - rep.seen_at <= self.ttl_s)
            .map(|(node, rep)| (node, &rep.ports))
            .collect();

        if fresh.len() < 2 {
            return RdmaTopologySnapshot {
                links: self.configured.clone(),
                source: "config",
                discovered_nodes: fresh.len(),
            };
        }

        let mut links: Vec<RdmaLinkConfig> = Vec::new();
        let mut seen_edges: HashSet<(String, String, String, String)> = HashSet::new();

        for i in 0..fresh.len() {
            let (node_a, ports_a) = fresh[i];
            for (node_b, ports_b) in fresh.iter().skip(i + 1) {
                for pa in ports_a {
                    let Some(rem_a) = pa.remote_uuid.as_deref() else {
                        continue;
                    };
                    for pb in *ports_b {
                        if pb.local_uuid != rem_a {
                            continue;
                        }
                        if pb.remote_uuid.as_deref() != Some(pa.local_uuid.as_str()) {
                            continue;
                        }
                        let key = (
                            node_a.clone(),
                            pa.dev.clone(),
                            (*node_b).clone(),
                            pb.dev.clone(),
                        );
                        if !seen_edges.insert(key) {
                            continue;
                        }
                        let preferred = self.configured_preferred(node_a, &pa.dev, node_b, &pb.dev);
                        links.push(RdmaLinkConfig {
                            a: node_a.clone(),
                            a_dev: pa.dev.clone(),
                            a_ip: pa.ipv4.clone().unwrap_or_default(),
                            b: (*node_b).clone(),
                            b_dev: pb.dev.clone(),
                            b_ip: pb.ipv4.clone().unwrap_or_default(),
                            preferred,
                        });
                    }
                }
            }
        }

        links.sort_by(|x, y| {
            x.a.cmp(&y.a)
                .then_with(|| x.b.cmp(&y.b))
                .then_with(|| y.preferred.cmp(&x.preferred))
                .then_with(|| x.a_dev.cmp(&y.a_dev))
                .then_with(|| x.b_dev.cmp(&y.b_dev))
        });

        RdmaTopologySnapshot {
            links,
            source: "discovered",
            discovered_nodes: fresh.len(),
        }
    }

    pub fn links(&self) -> Vec<RdmaLinkConfig> {
        self.snapshot().links
    }

    /// Return any unordered pairs `(a, b)` in `boxes` that have no live RDMA link.
    ///
    /// Returns `None` when the group is a full mesh, when `boxes.len() < 2`, or when no links
    /// are configured and hardware discovery has not yet warmed up (`config` with empty list).
    pub fn missing_mesh_pairs(&self, boxes: &[String]) -> Option<Vec<(String, String)>> {
        if boxes.len() < 2 {
            return None;
        }
        let snap = self.snapshot();
        if snap.source == "config" && snap.links.is_empty() {
            return None;
        }
        let mut missing = Vec::new();
        for i in 0..boxes.len() {
            for j in (i + 1)..boxes.len() {
                if RdmaLinkConfig::match_all_for_pair(&snap.links, &boxes[i], &boxes[j]).is_empty()
                {
                    missing.push((boxes[i].clone(), boxes[j].clone()));
                }
            }
        }
        (!missing.is_empty()).then_some(missing)
    }

    fn configured_preferred(&self, a: &str, a_dev: &str, b: &str, b_dev: &str) -> bool {
        self.configured.iter().any(|l| {
            l.preferred
                && ((l.a == a && l.a_dev == a_dev && l.b == b && l.b_dev == b_dev)
                    || (l.a == b && l.a_dev == b_dev && l.b == a && l.b_dev == a_dev))
        })
    }
}

/// Parse and sanitize an agent's `rdma_topology` JSON array into `Vec<RdmaPortTopology>`.
pub fn parse_rdma_topology(val: Option<&Value>) -> Option<Vec<RdmaPortTopology>> {
    let arr = val?.as_array()?;
    let mut out = Vec::with_capacity(arr.len().min(64));
    for item in arr.iter().take(64) {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let Some(dev) = obj
            .get("dev")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 64)
        else {
            continue;
        };
        let Some(local_uuid) = obj
            .get("local_uuid")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty() && s.len() <= 64)
        else {
            continue;
        };
        let remote_uuid = obj
            .get("remote_uuid")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty() && s.len() <= 64);
        let state = obj
            .get("state")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty() && s.len() <= 32);
        let ipv4 = obj
            .get("ipv4")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 45)
            .map(str::to_string);
        out.push(RdmaPortTopology {
            dev: dev.to_string(),
            local_uuid,
            remote_uuid,
            state,
            ipv4,
        });
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn mk_port(dev: &str, local: &str, remote: Option<&str>, ip: Option<&str>) -> RdmaPortTopology {
        RdmaPortTopology {
            dev: dev.to_string(),
            local_uuid: local.to_string(),
            remote_uuid: remote.map(str::to_string),
            state: Some(if remote.is_some() { "active" } else { "down" }.to_string()),
            ipv4: ip.map(str::to_string),
        }
    }

    #[test]
    fn reciprocal_matching_discovers_single_and_multi_wire_links_and_hotplug() {
        let now = Arc::new(AtomicU64::new(1000));
        let clock: Clock = {
            let now = Arc::clone(&now);
            Arc::new(move || now.load(Ordering::SeqCst) as f64)
        };
        let pref = RdmaLinkConfig {
            a: "studio3".into(),
            a_dev: "rdma_en4".into(),
            a_ip: "10.254.34.3".into(),
            b: "studio4".into(),
            b_dev: "rdma_en4".into(),
            b_ip: "10.254.34.4".into(),
            preferred: true,
        };
        let store = RdmaTopologyStore::with_clock_and_ttl(vec![pref], clock, 60.0);

        // Before 2 nodes report, falls back to configured links.
        let s0 = store.snapshot();
        assert_eq!(s0.source, "config");
        assert_eq!(s0.links.len(), 1);

        // Report studio3 + studio4 with TWO parallel cables (rdma_en4<->rdma_en4 + rdma_en2<->rdma_en3).
        store.update_node(
            "studio3",
            vec![
                mk_port("rdma_en4", "U3-4", Some("U4-4"), Some("10.254.34.3")),
                mk_port("rdma_en2", "U3-2", Some("U4-3"), Some("10.254.134.3")),
            ],
        );
        // Only 1 node reported so far -> still config fallback.
        assert_eq!(store.snapshot().source, "config");

        store.update_node(
            "studio4",
            vec![
                mk_port("rdma_en4", "U4-4", Some("U3-4"), Some("10.254.34.4")),
                mk_port("rdma_en3", "U4-3", Some("U3-2"), Some("10.254.134.4")),
            ],
        );

        let s1 = store.snapshot();
        assert_eq!(s1.source, "discovered");
        assert_eq!(s1.discovered_nodes, 2);
        assert_eq!(s1.links.len(), 2);
        // Preferred link comes first.
        assert_eq!(s1.links[0].a_dev, "rdma_en4");
        assert_eq!(s1.links[0].b_dev, "rdma_en4");
        assert!(s1.links[0].preferred);
        assert_eq!(s1.links[1].a_dev, "rdma_en2");
        assert_eq!(s1.links[1].b_dev, "rdma_en3");
        assert!(!s1.links[1].preferred);

        // Unilateral unplug (only studio4 updated so far): reciprocal check drops link immediately.
        store.update_node(
            "studio4",
            vec![
                mk_port("rdma_en4", "U4-4", None, None),
                mk_port("rdma_en3", "U4-3", Some("U3-2"), Some("10.254.34.4")),
            ],
        );
        let s2 = store.snapshot();
        assert_eq!(s2.links.len(), 1);
        assert_eq!(s2.links[0].a_dev, "rdma_en2");
        assert_eq!(s2.links[0].b_dev, "rdma_en3");

        // Move the unplugged cable to studio2<->studio3 without touching config.
        store.update_node(
            "studio2",
            vec![mk_port("rdma_en4", "U2-4", Some("U3-4"), Some("10.254.23.2"))],
        );
        store.update_node(
            "studio3",
            vec![
                mk_port("rdma_en4", "U3-4", Some("U2-4"), Some("10.254.23.3")),
                mk_port("rdma_en2", "U3-2", Some("U4-3"), Some("10.254.34.3")),
            ],
        );
        let s3 = store.snapshot();
        assert_eq!(s3.links.len(), 2);
        assert_eq!(s3.links[0].a, "studio2");
        assert_eq!(s3.links[0].b, "studio3");
        assert_eq!(s3.links[0].a_dev, "rdma_en4");
        assert_eq!(s3.links[0].b_dev, "rdma_en4");
        assert_eq!(s3.links[1].a, "studio3");
        assert_eq!(s3.links[1].b, "studio4");

        // Missing mesh pair check: studio2<->studio4 has no cable.
        let boxes: Vec<String> = ["studio2", "studio3", "studio4"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            store.missing_mesh_pairs(&boxes),
            Some(vec![("studio2".to_string(), "studio4".to_string())])
        );

        // Stale expiry past TTL drops back to config.
        now.store(1100, Ordering::SeqCst);
        let s4 = store.snapshot();
        assert_eq!(s4.source, "config");
        assert_eq!(s4.discovered_nodes, 0);
    }

    #[test]
    fn parse_rdma_topology_normalizes_and_skips_invalid() {
        let val = json!([
            {"dev": "rdma_en2", "local_uuid": "9d1f-abc", "remote_uuid": "af97-def", "state": "ACTIVE", "ipv4": "10.254.12.1"},
            {"dev": "", "local_uuid": "bad"},
            {"dev": "rdma_en4", "local_uuid": "3b22-xyz", "remote_uuid": null, "state": "down"}
        ]);
        let parsed = parse_rdma_topology(Some(&val)).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].local_uuid, "9D1F-ABC");
        assert_eq!(parsed[0].remote_uuid.as_deref(), Some("AF97-DEF"));
        assert_eq!(parsed[0].state.as_deref(), Some("active"));
        assert_eq!(parsed[0].ipv4.as_deref(), Some("10.254.12.1"));
        assert_eq!(parsed[1].remote_uuid, None);
    }
}
