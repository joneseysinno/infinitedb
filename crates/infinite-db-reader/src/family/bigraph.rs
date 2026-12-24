//! Place forest plus a link hypergraph (R13).
//!
//! A port is a link endpoint whose node is the edge's home container. Sites and
//! open names are the composition interface (D-R12).

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::claim::Claim;
use infinite_db::ids::NodeId;

use crate::cap::{
    AttachMode, Attachment, AttachmentRow, Containment, Incidence, Interface, PortRow, Ports,
};
use crate::claim_graph::ClaimGraph;
use crate::claim_graph::kind_claims;
use crate::family::place::PlaceForest;
use crate::mono::Resolved;
use crate::mono::Sealed;
use crate::profile::Profile;
use crate::registry::{ATTACH_BOUNDARY, ATTACH_DISTRIBUTIVE};
use crate::source::Admitted;

/// Place and link, read together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bigraph {
    forest: PlaceForest,
    links: ClaimGraph,
    profile: Profile,
    sites: Vec<(NodeId, u64)>,
    /// Port declarations read from `port_kind` claims, including one-ended ones.
    declared_ports: Vec<(NodeId, String)>,
}

impl Bigraph {
    /// Read `admitted` with `profile`.
    pub fn read(admitted: &Admitted, profile: &Profile) -> Sealed<Self> {
        let forest = PlaceForest::from_claims(admitted, profile);
        let links = forest.value().links().clone();
        let (forest, _) = forest.into_parts();
        let sites = place_sites(admitted.claims(), profile);
        let declared_ports = declared_ports(admitted.claims(), profile);
        Sealed::new(
            Self {
                forest,
                links,
                profile: profile.clone(),
                sites,
                declared_ports,
            },
            admitted.cut(),
        )
    }

    /// The place forest.
    pub fn forest(&self) -> &PlaceForest {
        &self.forest
    }

    /// Link hypergraph. Membership edges are not links (INV-R-FORGET).
    pub fn links(&self) -> &ClaimGraph {
        &self.links
    }

    /// Profile this view was built with.
    pub fn profile(&self) -> &Profile {
        &self.profile
    }

    /// Hash of the boundary attachments and ports on `node`.
    ///
    /// Interior place edges do not change it (INV-BG-BOUNDARY-DAMPING).
    pub fn boundary_summary(&self, node: NodeId) -> u64 {
        let mut rows = self.attachments(node);
        for edge in self.links.incident_edges(node) {
            rows.extend(
                self.ports_of(*edge)
                    .into_iter()
                    .filter(|port| port.node == node)
                    .map(|port| AttachmentRow {
                        edge: port.edge,
                        role: port.role,
                        node: port.node,
                        mode: AttachMode::Boundary,
                    }),
            );
        }
        rows.sort();
        rows.dedup();
        let mut bytes = Vec::new();
        for row in rows {
            bytes.extend_from_slice(&row.edge.raw().to_le_bytes());
            bytes.extend_from_slice(row.role.as_bytes());
            bytes.extend_from_slice(&row.node.raw().to_le_bytes());
            bytes.push(match row.mode {
                AttachMode::Boundary => 1,
                AttachMode::Distributive => 2,
            });
        }
        fnv(&bytes)
    }

    /// The ends of `edge` that sit on its home container.
    fn ports_of(&self, edge: NodeId) -> Vec<PortRow> {
        let Some(edge) = self.links.edge(edge) else {
            return Vec::new();
        };
        if edge.claim.kind().as_str() == self.profile.port_kind {
            return Vec::new();
        }
        let Resolved::Known(Some(home)) = self.forest.home_of(edge.id) else {
            return Vec::new();
        };
        let at_home = edge.ends.iter().filter(|end| end.node == home);
        at_home
            .map(|end| PortRow {
                edge: edge.id,
                role: end.role.clone(),
                node: end.node,
            })
            .collect()
    }

    /// Declared ports with no link endpoint of that role on the container.
    pub fn port_contract(&self) -> Vec<NodeId> {
        let mut required: BTreeMap<NodeId, BTreeSet<String>> = BTreeMap::new();
        for (node, role) in &self.declared_ports {
            required.entry(*node).or_default().insert(role.clone());
        }
        let mut violations = Vec::new();
        for (node, roles) in required {
            for role in roles {
                let bound = self.links.incident_edges(node).iter().any(|edge| {
                    self.links.endpoints_of(*edge).iter().any(|end| {
                        end.node == node
                            && end.role == role
                            && self.links.edge(*edge).is_some_and(|found| {
                                found.claim.kind().as_str() != self.profile.port_kind
                            })
                    })
                });
                if !bound {
                    violations.push(node);
                }
            }
        }
        violations.sort();
        violations.dedup();
        violations
    }
}

impl Containment for Bigraph {
    fn parent_of(&self, node: NodeId) -> Resolved<Option<NodeId>> {
        self.forest.parent_of(node)
    }
    fn children_of(&self, node: NodeId) -> Vec<NodeId> {
        self.forest.children_of(node)
    }
    fn ancestors_of(&self, node: NodeId) -> Resolved<Vec<NodeId>> {
        self.forest.ancestors_of(node)
    }
    fn depth_of(&self, node: NodeId) -> Resolved<usize> {
        self.forest.depth_of(node)
    }
    fn lowest_common(&self, nodes: &[NodeId]) -> Resolved<Option<NodeId>> {
        self.forest.lowest_common(nodes)
    }
    fn home_of(&self, edge: NodeId) -> Resolved<Option<NodeId>> {
        self.forest.home_of(edge)
    }
}

impl Ports for Bigraph {
    fn ports(&self) -> Vec<PortRow> {
        let mut rows = Vec::new();
        for edge in self.links.edges() {
            rows.extend(self.ports_of(edge.id));
        }
        rows.sort();
        rows.dedup();
        rows
    }
}

impl Attachment for Bigraph {
    fn attachments(&self, node: NodeId) -> Vec<AttachmentRow> {
        let mut rows = Vec::new();
        let edges = self.links.incident_edges(node).to_vec();
        for edge in edges {
            for end in self.links.endpoints_of(edge) {
                if end.node != node {
                    continue;
                }
                if let Some(mode) = attach_mode(&end.tags, self.profile.attachment_tag) {
                    rows.push(AttachmentRow {
                        edge,
                        role: end.role.clone(),
                        node,
                        mode,
                    });
                }
            }
        }
        rows.sort();
        rows
    }
}

impl Interface for Bigraph {
    fn sites(&self) -> Vec<(NodeId, u64)> {
        self.sites.clone()
    }

    fn open_names(&self) -> Vec<(u64, Vec<NodeId>)> {
        let mut names: BTreeMap<u64, BTreeSet<NodeId>> = BTreeMap::new();
        for edge in self.links.edges() {
            for end in &edge.ends {
                if let Some((_, value)) = end
                    .tags
                    .iter()
                    .find(|(tag, _)| *tag == self.profile.name_tag)
                {
                    names.entry(*value).or_default().insert(end.node);
                }
            }
        }
        names
            .into_iter()
            .map(|(value, nodes)| (value, nodes.into_iter().collect()))
            .collect()
    }
}

pub(crate) fn attach_mode(
    tags: &[(infinite_db::tags::TagId, u64)],
    tag: infinite_db::tags::TagId,
) -> Option<AttachMode> {
    let value = tags
        .iter()
        .find(|(id, _)| *id == tag)
        .map(|(_, value)| *value)?;
    match value {
        ATTACH_BOUNDARY => Some(AttachMode::Boundary),
        ATTACH_DISTRIBUTIVE => Some(AttachMode::Distributive),
        _ => None,
    }
}

fn fnv(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Site indexes carried by place claims. Place claims are not links, so this
/// walks the claim list rather than the link graph.
pub fn place_sites(claims: &[Claim], profile: &Profile) -> Vec<(NodeId, u64)> {
    let mut sites = Vec::new();
    for claim in crate::claim_graph::kind_claims_in(claims, &profile.containment_kind_list()) {
        let Some(value) = claim.tags().get(profile.site_tag) else {
            continue;
        };
        if let Some(child) = claim
            .endpoints()
            .iter()
            .find(|end| {
                crate::claim_graph::endpoint_polarity(claim.kind().as_str(), end, profile)
                    == infinite_db::kind::Polarity::Head
            })
            .map(|end| end.node())
        {
            sites.push((child, value));
        }
    }
    sites.sort();
    sites.dedup();
    sites
}

/// One-ended port declarations never become links. Read them from the claims.
fn declared_ports(claims: &[Claim], profile: &Profile) -> Vec<(NodeId, String)> {
    let mut rows = Vec::new();
    for claim in kind_claims(claims, &profile.port_kind) {
        for end in claim.endpoints() {
            rows.push((end.node(), end.role().as_str().to_string()));
        }
    }
    rows.sort();
    rows.dedup();
    rows
}
