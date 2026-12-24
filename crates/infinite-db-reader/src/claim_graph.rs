//! Normalized incidence shared by every family.
//!
//! Built from a source and a profile. Dangling endpoints are nodes. An edge id
//! is a node when some endpoint names it (D-B1, edges as nodes).

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId};
use infinite_db::kind::Polarity;
use infinite_db::tags::{TagId, TagSet};

use crate::cap::{Adjacency, Dir, Incidence, Nodes, Weights};
use crate::mono::Sealed;
use crate::profile::Profile;
use crate::select::Selector;
use crate::source::{Admitted, latest};

/// One endpoint in a view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct End {
    /// The named node. It need not have a claim of its own.
    pub node: NodeId,
    /// Role text. A port name when this end sits on the home container.
    pub role: String,
    /// Polarity after a profile role override.
    pub polarity: Polarity,
    /// Endpoint tags.
    pub tags: Vec<(TagId, u64)>,
}

/// One edge in a view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Edge {
    /// Claim id.
    pub id: NodeId,
    /// The claim the edge was read from. Merged edges keep the lowest id's claim.
    pub claim: Claim,
    /// Endpoints in stored order.
    pub ends: Vec<End>,
    /// Weight from the profile's weight tag, or 1. Merges sum this.
    pub weight: u64,
}

impl Edge {
    /// Endpoint node ids, sorted. This is the order key together with the edge id (D-R10).
    pub fn endpoint_key(&self) -> Vec<NodeId> {
        let mut nodes: Vec<NodeId> = self.ends.iter().map(|end| end.node).collect();
        nodes.sort();
        nodes
    }
}

/// Sort key: endpoints, then the edge id.
pub fn edge_sort_key(edge: &Edge) -> (Vec<NodeId>, NodeId) {
    (edge.endpoint_key(), edge.id)
}

fn merge_key(edge: &Edge) -> Vec<(NodeId, u8)> {
    let mut parts: Vec<(NodeId, u8)> = edge
        .ends
        .iter()
        .map(|end| (end.node, polarity_rank(end.polarity)))
        .collect();
    parts.sort();
    parts
}

fn polarity_rank(polarity: Polarity) -> u8 {
    match polarity {
        Polarity::Tail => 0,
        Polarity::Head => 1,
        Polarity::Neutral => 2,
    }
}

/// Link graph of one profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimGraph {
    profile_name: String,
    profile_pin: Option<(NodeId, RevisionId)>,
    nodes: BTreeSet<NodeId>,
    edges: BTreeMap<NodeId, Edge>,
    incident: BTreeMap<NodeId, Vec<NodeId>>,
    /// Edges currently naming each endpoint. Keeps `nodes` current without a full scan.
    endpoint_refs: BTreeMap<NodeId, u32>,
}

impl ClaimGraph {
    /// Links selected by `profile` from the latest live revision of each id.
    pub fn from_claims(claims: &[Claim], profile: &Profile) -> Self {
        let mut graph = Self {
            profile_name: profile.name.clone(),
            profile_pin: None,
            nodes: BTreeSet::new(),
            edges: BTreeMap::new(),
            incident: BTreeMap::new(),
            endpoint_refs: BTreeMap::new(),
        };
        for claim in latest(claims) {
            if claim.endpoints().is_empty() {
                if profile
                    .node_kinds
                    .iter()
                    .any(|kind| kind == claim.kind().as_str())
                {
                    graph.nodes.insert(claim.id());
                }
                continue;
            }
            if profile.binary_only && claim.endpoints().len() != 2 {
                continue;
            }
            if profile.is_containment_kind(claim.kind().as_str())
                || profile.is_membership_kind(claim.kind().as_str())
            {
                continue;
            }
            if !profile.edge.matches(&claim) {
                continue;
            }
            graph.insert_edge(edge_from_claim(&claim, profile), true);
        }
        graph.finish_index();
        graph
    }

    /// [`Self::from_claims`] sealed at the cut that admitted `claims`.
    pub fn from_admitted(admitted: &Admitted, profile: &Profile) -> Sealed<Self> {
        Sealed::new(
            Self::from_claims(admitted.claims(), profile),
            admitted.cut(),
        )
    }

    /// Drop an edge id and its incidence. Only that edge's endpoints change.
    #[cfg(feature = "incremental")]
    pub(crate) fn retract(&mut self, id: NodeId, explicit: &BTreeSet<NodeId>) {
        let Some(edge) = self.edges.remove(&id) else {
            self.sync_node(id, explicit);
            return;
        };
        let mut seen = BTreeSet::new();
        for end in &edge.ends {
            if !seen.insert(end.node) {
                continue;
            }
            if let Some(list) = self.incident.get_mut(&end.node) {
                if let Ok(at) = list.binary_search(&id) {
                    list.remove(at);
                }
            }
            let left = self
                .endpoint_refs
                .get(&end.node)
                .copied()
                .unwrap_or(0)
                .saturating_sub(1);
            if left == 0 {
                self.endpoint_refs.remove(&end.node);
            } else {
                self.endpoint_refs.insert(end.node, left);
            }
            self.sync_node(end.node, explicit);
        }
        self.sync_node(id, explicit);
    }

    /// Insert one visible claim the way [`Self::from_claims`] would, without a full reindex.
    #[cfg(feature = "incremental")]
    pub(crate) fn admit_one(
        &mut self,
        claim: &Claim,
        profile: &Profile,
        explicit: &mut BTreeSet<NodeId>,
    ) {
        if claim.tombstone() {
            return;
        }
        if claim.endpoints().is_empty() {
            if profile
                .node_kinds
                .iter()
                .any(|kind| kind == claim.kind().as_str())
            {
                explicit.insert(claim.id());
                self.nodes.insert(claim.id());
            }
            return;
        }
        if profile.binary_only && claim.endpoints().len() != 2 {
            return;
        }
        if profile.is_containment_kind(claim.kind().as_str())
            || profile.is_membership_kind(claim.kind().as_str())
        {
            return;
        }
        if !profile.edge.matches(claim) {
            return;
        }
        self.insert_edge(edge_from_claim(claim, profile), true);
    }

    /// Node set = explicit node claims plus every current endpoint.
    #[cfg(feature = "incremental")]
    #[allow(dead_code)]
    pub(crate) fn sync_nodes(&mut self, explicit: &BTreeSet<NodeId>) {
        let endpoints: Vec<NodeId> = self.endpoint_refs.keys().copied().collect();
        for node in explicit.iter().copied().chain(endpoints) {
            self.sync_node(node, explicit);
        }
        let stale: Vec<NodeId> = self
            .nodes
            .iter()
            .copied()
            .filter(|node| !explicit.contains(node) && !self.endpoint_refs.contains_key(node))
            .collect();
        for node in stale {
            self.sync_node(node, explicit);
        }
    }

    #[cfg(feature = "incremental")]
    fn sync_node(&mut self, node: NodeId, explicit: &BTreeSet<NodeId>) {
        if explicit.contains(&node) || self.endpoint_refs.contains_key(&node) {
            self.nodes.insert(node);
        } else {
            self.nodes.remove(&node);
            if self.incident.get(&node).is_some_and(Vec::is_empty) {
                self.incident.remove(&node);
            }
        }
    }

    /// Record that this view was read through a stored profile (D-R5).
    pub fn with_profile_pin(mut self, id: NodeId, revision: RevisionId) -> Self {
        self.profile_pin = Some((id, revision));
        self
    }

    /// Profile name.
    pub fn profile_name(&self) -> &str {
        &self.profile_name
    }

    /// `(id, revision)` of a stored profile, when the view was built from one.
    pub fn profile_pin(&self) -> Option<(NodeId, RevisionId)> {
        self.profile_pin
    }

    /// Edges in endpoint-key order.
    pub fn edges(&self) -> Vec<&Edge> {
        let mut edges: Vec<&Edge> = self.edges.values().collect();
        edges.sort_by_key(|edge| edge_sort_key(edge));
        edges
    }

    /// Edge ids in endpoint-key order.
    pub fn edge_ids(&self) -> Vec<NodeId> {
        self.edges().into_iter().map(|edge| edge.id).collect()
    }

    /// The edge, if present.
    pub fn edge(&self, id: NodeId) -> Option<&Edge> {
        self.edges.get(&id)
    }

    /// Replace the edge map and reindex. Used by combinators.
    pub fn from_parts(
        profile_name: impl Into<String>,
        nodes: BTreeSet<NodeId>,
        edges: BTreeMap<NodeId, Edge>,
    ) -> Self {
        let mut graph = Self {
            profile_name: profile_name.into(),
            profile_pin: None,
            nodes,
            edges,
            incident: BTreeMap::new(),
            endpoint_refs: BTreeMap::new(),
        };
        graph.reindex();
        graph
    }

    /// Merge parallel undirected edges that share an endpoint key.
    ///
    /// The surviving id is the lowest. Weights sum. Needs the full parallel
    /// set, so the caller passes a cut and returns [`crate::Sealed`].
    pub fn merge_parallel(&self) -> Self {
        let mut groups: BTreeMap<Vec<(NodeId, u8)>, Vec<&Edge>> = BTreeMap::new();
        for edge in self.edges.values() {
            groups.entry(merge_key(edge)).or_default().push(edge);
        }
        let mut edges = BTreeMap::new();
        for group in groups.values() {
            let mut ordered = group.clone();
            ordered.sort_by_key(|edge| edge.id);
            let first = ordered[0];
            let weight = ordered.iter().map(|edge| edge.weight).sum();
            let mut merged = first.clone();
            merged.weight = weight;
            edges.insert(merged.id, merged);
        }
        let nodes = nodes_of(&edges, &self.explicit_nodes());
        Self::from_parts(self.profile_name.clone(), nodes, edges).with_pin(self.profile_pin)
    }

    fn with_pin(mut self, pin: Option<(NodeId, RevisionId)>) -> Self {
        self.profile_pin = pin;
        self
    }

    fn explicit_nodes(&self) -> BTreeSet<NodeId> {
        let endpoints: BTreeSet<NodeId> = self
            .edges
            .values()
            .flat_map(|edge| edge.ends.iter().map(|end| end.node))
            .collect();
        self.nodes.difference(&endpoints).copied().collect()
    }

    fn insert_edge(&mut self, edge: Edge, record_endpoints: bool) {
        if record_endpoints {
            let mut seen = BTreeSet::new();
            for end in &edge.ends {
                if !seen.insert(end.node) {
                    continue;
                }
                self.nodes.insert(end.node);
                *self.endpoint_refs.entry(end.node).or_default() += 1;
                let list = self.incident.entry(end.node).or_default();
                if let Err(at) = list.binary_search(&edge.id) {
                    list.insert(at, edge.id);
                }
            }
        }
        self.edges.insert(edge.id, edge);
    }

    pub(crate) fn finish_index(&mut self) {
        for list in self.incident.values_mut() {
            list.sort();
            list.dedup();
        }
    }

    fn reindex(&mut self) {
        self.incident.clear();
        self.endpoint_refs.clear();
        for edge in self.edges.values() {
            let mut seen = BTreeSet::new();
            for end in &edge.ends {
                if !seen.insert(end.node) {
                    continue;
                }
                *self.endpoint_refs.entry(end.node).or_default() += 1;
                self.incident.entry(end.node).or_default().push(edge.id);
            }
        }
        for list in self.incident.values_mut() {
            list.sort();
            list.dedup();
        }
    }
}

impl Nodes for ClaimGraph {
    fn nodes(&self) -> Vec<NodeId> {
        self.nodes.iter().copied().collect()
    }

    fn has_node(&self, id: NodeId) -> bool {
        self.nodes.contains(&id)
    }
}

impl Incidence for ClaimGraph {
    fn incident_edges(&self, node: NodeId) -> &[NodeId] {
        self.incident.get(&node).map(Vec::as_slice).unwrap_or(&[])
    }

    fn endpoints_of(&self, edge: NodeId) -> &[End] {
        self.edges
            .get(&edge)
            .map(|edge| edge.ends.as_slice())
            .unwrap_or(&[])
    }
}

impl Adjacency for ClaimGraph {
    fn by_ends(&self, dir: Dir) -> Option<Dir> {
        Some(dir)
    }
}

impl Weights for ClaimGraph {
    fn weight_of(&self, edge: NodeId) -> u64 {
        self.edges.get(&edge).map(|edge| edge.weight).unwrap_or(0)
    }
}

fn edge_from_claim(claim: &Claim, profile: &Profile) -> Edge {
    let ends = claim
        .endpoints()
        .iter()
        .map(|endpoint| end_from(claim.kind().as_str(), endpoint, profile))
        .collect();
    Edge {
        id: claim.id(),
        weight: claim.tags().get(profile.weight_tag).unwrap_or(1),
        claim: claim.clone(),
        ends,
    }
}

pub(crate) fn endpoint_polarity(kind: &str, endpoint: &Endpoint, profile: &Profile) -> Polarity {
    if profile.orient_by_role {
        if let Some(polarity) = profile.role_polarity_for(kind, endpoint.role().as_str()) {
            return polarity;
        }
    }
    if endpoint.polarity() == Polarity::Neutral {
        profile
            .role_polarity_for(kind, endpoint.role().as_str())
            .unwrap_or(Polarity::Neutral)
    } else {
        endpoint.polarity()
    }
}

fn end_from(kind: &str, endpoint: &Endpoint, profile: &Profile) -> End {
    let polarity = endpoint_polarity(kind, endpoint, profile);
    End {
        node: endpoint.node(),
        role: endpoint.role().as_str().to_string(),
        polarity,
        tags: tag_pairs(endpoint.tags()),
    }
}

pub(crate) fn tag_pairs(tags: &TagSet) -> Vec<(TagId, u64)> {
    tags.iter().collect()
}

fn nodes_of(edges: &BTreeMap<NodeId, Edge>, explicit: &BTreeSet<NodeId>) -> BTreeSet<NodeId> {
    let mut nodes = explicit.clone();
    for edge in edges.values() {
        for end in &edge.ends {
            nodes.insert(end.node);
        }
    }
    nodes
}

/// Latest claims whose kind text is `kind`.
pub fn kind_claims(claims: &[Claim], kind: &str) -> Vec<Claim> {
    latest(claims)
        .into_iter()
        .filter(|claim| claim.kind().as_str() == kind)
        .collect()
}

/// Latest claims whose kind is one of `kinds`.
pub fn kind_claims_in(claims: &[Claim], kinds: &[String]) -> Vec<Claim> {
    latest(claims)
        .into_iter()
        .filter(|claim| kinds.iter().any(|kind| claim.kind().as_str() == kind))
        .collect()
}

/// Build the graph a stored `reader_profile` claim describes, and pin that claim.
#[cfg(feature = "profiles-as-claims")]
pub fn from_stored(
    profile_claim: &Claim,
    claims: &[Claim],
) -> Result<ClaimGraph, crate::ReaderError> {
    let profile = crate::profile::from_claim(profile_claim)?;
    Ok(ClaimGraph::from_claims(claims, &profile)
        .with_profile_pin(profile_claim.id(), profile_claim.revision()))
}

/// Apply `selector` to the latest claims.
pub fn matching<'a>(claims: &'a [Claim], selector: &Selector) -> Vec<&'a Claim> {
    claims
        .iter()
        .filter(|claim| selector.matches(claim))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use infinite_db::claim::Endpoint;
    use infinite_db::ids::SpaceId;
    use infinite_db::kind::{Directionality, Kind, Role};
    use infinite_db::tags::TagSet;

    fn undirected(id: u128, nodes: &[u128]) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("link"),
        )
        .with_endpoints(
            nodes
                .iter()
                .map(|node| Endpoint::new(Role::new("n"), NodeId::from_raw(*node)))
                .collect(),
        )
    }

    #[test]
    fn a_dangling_endpoint_is_a_node() {
        let graph = ClaimGraph::from_claims(&[undirected(10, &[1, 99])], &Profile::graph());
        assert!(graph.has_node(NodeId::from_raw(99)));
        assert!(graph.edge(NodeId::from_raw(10)).is_some());
    }

    #[test]
    fn role_override_fills_neutral_polarity() {
        let mut tags = TagSet::new();
        tags.insert(Profile::graph().weight_tag, 4);
        let claim = undirected(10, &[1, 2]).with_tags(tags);
        let mut profile = Profile::graph();
        profile.role_polarity.insert("n".into(), Polarity::Tail);
        let graph = ClaimGraph::from_claims(&[claim], &profile);
        assert!(
            graph
                .endpoints_of(NodeId::from_raw(10))
                .iter()
                .all(|end| end.polarity == Polarity::Tail)
        );
        assert_eq!(graph.weight_of(NodeId::from_raw(10)), 4);
        let _ = Directionality::Undirected;
    }

    #[test]
    fn orient_by_role_overrides_stored_polarity() {
        let claim = Claim::new(
            NodeId::from_raw(10),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("link"),
        )
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("in"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("item"), NodeId::from_raw(2)).with_polarity(Polarity::Head),
        ]);
        let mut stored = Profile::digraph();
        stored.role_polarity.insert("in".into(), Polarity::Head);
        stored.role_polarity.insert("item".into(), Polarity::Tail);
        let kept = ClaimGraph::from_claims(std::slice::from_ref(&claim), &stored);
        assert_eq!(
            kept.endpoints_of(NodeId::from_raw(10))[0].polarity,
            Polarity::Tail
        );

        let oriented = stored.with_orient_by_role(true);
        let graph = ClaimGraph::from_claims(&[claim], &oriented);
        let ends = graph.endpoints_of(NodeId::from_raw(10));
        assert_eq!(ends[0].polarity, Polarity::Head);
        assert_eq!(ends[1].polarity, Polarity::Tail);
    }

    #[test]
    fn by_kind_polarity_wins_over_the_role_map() {
        let claim = Claim::new(
            NodeId::from_raw(10),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("scope"),
        )
        .with_endpoints(vec![
            Endpoint::new(Role::new("edition"), NodeId::from_raw(1)),
            Endpoint::new(Role::new("symbol"), NodeId::from_raw(2)),
        ]);
        let mut profile = Profile::graph();
        profile
            .role_polarity
            .insert("edition".into(), Polarity::Head);
        profile = profile.with_role_polarity_by_kind(vec![(
            "scope".into(),
            "edition".into(),
            Polarity::Tail,
        )]);
        let graph = ClaimGraph::from_claims(&[claim], &profile);
        assert_eq!(
            graph.endpoints_of(NodeId::from_raw(10))[0].polarity,
            Polarity::Tail
        );
    }

    #[test]
    fn missing_by_kind_falls_back_to_the_role_map() {
        let claim = Claim::new(
            NodeId::from_raw(10),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("other"),
        )
        .with_endpoints(vec![
            Endpoint::new(Role::new("edition"), NodeId::from_raw(1)),
            Endpoint::new(Role::new("symbol"), NodeId::from_raw(2)),
        ]);
        let mut profile = Profile::graph();
        profile
            .role_polarity
            .insert("edition".into(), Polarity::Head);
        profile = profile.with_role_polarity_by_kind(vec![(
            "scope".into(),
            "edition".into(),
            Polarity::Tail,
        )]);
        let graph = ClaimGraph::from_claims(&[claim], &profile);
        assert_eq!(
            graph.endpoints_of(NodeId::from_raw(10))[0].polarity,
            Polarity::Head
        );
    }

    #[test]
    fn by_kind_fills_neutral_and_leaves_stored_polarity() {
        let claim = Claim::new(
            NodeId::from_raw(10),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("scope"),
        )
        .with_endpoints(vec![
            Endpoint::new(Role::new("edition"), NodeId::from_raw(1)).with_polarity(Polarity::Head),
            Endpoint::new(Role::new("symbol"), NodeId::from_raw(2)),
        ]);
        let profile = Profile::graph().with_role_polarity_by_kind(vec![
            ("scope".into(), "edition".into(), Polarity::Tail),
            ("scope".into(), "symbol".into(), Polarity::Head),
        ]);
        let graph = ClaimGraph::from_claims(std::slice::from_ref(&claim), &profile);
        let ends = graph.endpoints_of(NodeId::from_raw(10));
        assert_eq!(ends[0].polarity, Polarity::Head);
        assert_eq!(ends[1].polarity, Polarity::Head);

        let oriented = profile.with_orient_by_role(true);
        let graph = ClaimGraph::from_claims(&[claim], &oriented);
        let ends = graph.endpoints_of(NodeId::from_raw(10));
        assert_eq!(ends[0].polarity, Polarity::Tail);
        assert_eq!(ends[1].polarity, Polarity::Head);
    }
}
