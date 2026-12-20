//! `NodeId → (claim id, polarity)` for the latest live revision of each claim.
//! A second map keys the same rows by `(node, kind)` so a kind-filtered
//! lookup does not walk every edge on a hub (D-050-24).

use std::collections::BTreeMap;

use super::shared_vec::SharedVec;
use imbl::OrdMap;

use crate::claim::Claim;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{Kind, Polarity};
use crate::presence::Standing;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncidenceRow {
    pub node: NodeId,
    pub claim: NodeId,
    pub polarity: Polarity,
    pub space: SpaceId,
    pub revision: RevisionId,
    pub session: crate::hlc::SessionId,
    pub kind: Kind,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IncidenceIndex {
    by_node: OrdMap<NodeId, SharedVec<IncidenceRow>>,
    by_node_kind: OrdMap<(NodeId, Kind), SharedVec<IncidenceRow>>,
    /// Claim → nodes that hold one of its rows. Removal touches those nodes only.
    by_claim: OrdMap<NodeId, SharedVec<NodeId>>,
    /// Every admitted revision, oldest first. Live queries keep the latest.
    revisions: OrdMap<NodeId, SharedVec<(RevisionId, crate::hlc::SessionId, bool)>>,
}

impl IncidenceIndex {
    pub fn from_claims(claims: &[Claim]) -> Self {
        let mut index = Self::default();
        let mut ordered: Vec<&Claim> = claims.iter().collect();
        ordered.sort_by_key(|claim| (claim.id(), claim.revision()));
        for claim in ordered {
            index.admit_one(claim);
        }
        index
    }

    pub fn record(&mut self, row: IncidenceRow) {
        self.by_node
            .entry(row.node)
            .or_default()
            .push_back(row.clone());
        self.by_node_kind
            .entry((row.node, row.kind.clone()))
            .or_default()
            .push_back(row);
    }

    /// [`Self::from_claims`] under a reverse-index policy, keeping only the
    /// rows whose node `keep` accepts.
    pub fn from_claims_with(
        claims: &[Claim],
        policy: &crate::options::ReverseIndex,
        keep: impl Fn(NodeId) -> bool,
    ) -> Self {
        let mut index = Self::default();
        let mut ordered: Vec<&Claim> = claims.iter().collect();
        ordered.sort_by_key(|claim| (claim.id(), claim.revision()));
        for claim in ordered {
            index.admit_one_with(claim, policy, &keep);
        }
        index
    }

    /// Admit `claim` if its kind is indexed, with rows only for the nodes
    /// `keep` accepts (a partition keeps the nodes that route to it). Its
    /// revision is always recorded, so rows an earlier revision left here
    /// stop being live even when this revision's rows land elsewhere. A
    /// claim of a kind that is not indexed records its revision only when
    /// an earlier revision of the same id left rows; otherwise it is
    /// skipped entirely.
    pub fn admit_one_with(
        &mut self,
        claim: &Claim,
        policy: &crate::options::ReverseIndex,
        keep: impl Fn(NodeId) -> bool,
    ) {
        if policy.indexes(claim.kind().as_str()) {
            self.revisions.entry(claim.id()).or_default().push((
                claim.revision(),
                claim.session(),
                claim.tombstone(),
            ));
            if !claim.tombstone() {
                self.insert_claim_where(claim, keep);
            }
        } else if self.by_claim.contains_key(&claim.id()) {
            self.revisions.entry(claim.id()).or_default().push((
                claim.revision(),
                claim.session(),
                claim.tombstone(),
            ));
        }
    }

    pub fn admit_one(&mut self, claim: &Claim) {
        self.revisions.entry(claim.id()).or_default().push((
            claim.revision(),
            claim.session(),
            claim.tombstone(),
        ));
        if !claim.tombstone() {
            self.insert_claim(claim);
        }
    }

    /// Rows visible at `cut`. The latest admitted revision of each claim wins,
    /// including a tombstone, so a past cut still sees the revision it admits.
    pub fn incident_at(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        kind: Option<&Kind>,
        admits: impl Fn(crate::hlc::SessionId, RevisionId) -> bool,
    ) -> Vec<IncidenceRow> {
        let rows = self.rows_for(node, kind);
        let mut chosen: BTreeMap<NodeId, RevisionId> = BTreeMap::new();
        for row in &rows {
            if chosen.contains_key(&row.claim) {
                continue;
            }
            let Some(visible) = self.latest_admitted(row.claim, &admits).live() else {
                continue;
            };
            chosen.insert(row.claim, visible);
        }
        rows.into_iter()
            .filter(|row| chosen.get(&row.claim) == Some(&row.revision))
            .filter(|row| polarity.is_none_or(|want| row.polarity == want))
            .filter(|row| kind.is_none_or(|want| &row.kind == want))
            .cloned()
            .collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = &IncidenceRow> {
        self.by_node.values().flat_map(|rows| rows.iter())
    }

    pub fn incident(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        kind: Option<&Kind>,
    ) -> Vec<IncidenceRow> {
        self.rows_for(node, kind)
            .into_iter()
            .filter(|row| self.latest_live(row.claim).live() == Some(row.revision))
            .filter(|row| polarity.is_none_or(|want| row.polarity == want))
            .filter(|row| kind.is_none_or(|want| &row.kind == want))
            .cloned()
            .collect()
    }

    pub fn count(&self, node: NodeId, polarity: Option<Polarity>, kind: Option<&Kind>) -> usize {
        self.incident(node, polarity, kind).len()
    }

    fn rows_for(&self, node: NodeId, kind: Option<&Kind>) -> Vec<&IncidenceRow> {
        match kind {
            Some(kind) => self
                .by_node_kind
                .get(&(node, kind.clone()))
                .into_iter()
                .flat_map(|rows| rows.iter())
                .collect(),
            None => self
                .by_node
                .get(&node)
                .into_iter()
                .flat_map(|rows| rows.iter())
                .collect(),
        }
    }

    fn insert_claim(&mut self, claim: &Claim) {
        self.insert_claim_where(claim, |_| true);
    }

    fn insert_claim_where(&mut self, claim: &Claim, keep: impl Fn(NodeId) -> bool) {
        for endpoint in claim.endpoints() {
            let node = endpoint.node();
            if !keep(node) {
                continue;
            }
            let row = IncidenceRow {
                node,
                claim: claim.id(),
                polarity: endpoint.polarity(),
                space: claim.scope(),
                revision: claim.revision(),
                session: claim.session(),
                kind: claim.kind().clone(),
            };
            self.by_node.entry(node).or_default().push_back(row.clone());
            self.by_node_kind
                .entry((node, row.kind.clone()))
                .or_default()
                .push_back(row);
            let nodes = self.by_claim.entry(claim.id()).or_default();
            if !nodes.contains(&node) {
                nodes.push(node);
            }
        }
    }

    fn latest_live(&self, id: NodeId) -> Standing {
        Standing::of(
            self.revisions
                .get(&id)
                .and_then(|revisions| revisions.last())
                .map(|(revision, _session, tombstone)| (*revision, *tombstone)),
        )
    }

    fn latest_admitted(
        &self,
        id: NodeId,
        admits: &impl Fn(crate::hlc::SessionId, RevisionId) -> bool,
    ) -> Standing {
        Standing::of(
            self.revisions
                .get(&id)
                .and_then(|revisions| {
                    revisions
                        .iter()
                        .rev()
                        .find(|(revision, session, _)| admits(*session, *revision))
                })
                .map(|(revision, _session, tombstone)| (*revision, *tombstone)),
        )
    }

    #[cfg_attr(not(test), allow(dead_code))]
    fn remove_claim(&mut self, id: NodeId) {
        let Some(nodes) = self.by_claim.remove(&id) else {
            return;
        };
        for node in nodes {
            if let Some(rows) = self.by_node.get_mut(&node) {
                rows.retain(|row| row.claim != id);
                if rows.is_empty() {
                    self.by_node.remove(&node);
                }
            }
            let kinds: Vec<Kind> = self
                .by_node_kind
                .keys()
                .filter(|(n, _)| *n == node)
                .map(|(_, kind)| kind.clone())
                .collect();
            for kind in kinds {
                let key = (node, kind);
                let Some(rows) = self.by_node_kind.get_mut(&key) else {
                    continue;
                };
                rows.retain(|row| row.claim != id);
                if rows.is_empty() {
                    self.by_node_kind.remove(&key);
                }
            }
        }
        self.revisions.remove(&id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claim::Endpoint;
    use crate::kind::{Directionality, Role};

    fn directed(id: u128, tail: u128, head: u128) -> Claim {
        directed_kind(id, tail, head, "flow")
    }

    fn directed_kind(id: u128, tail: u128, head: u128, kind: &str) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new(kind),
        )
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("n"), NodeId::from_raw(tail)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("n"), NodeId::from_raw(head)).with_polarity(Polarity::Head),
        ])
    }

    #[test]
    fn a_hub_counts_outgoing_and_incoming_separately() {
        let mut claims = Vec::new();
        for id in 1u128..=120 {
            let other = id % 100 + 10;
            let edge = if id % 3 == 0 {
                directed(id, other, 200)
            } else {
                directed(id, 200, other)
            };
            claims.push(edge);
        }
        let index = IncidenceIndex::from_claims(&claims);
        let hub = NodeId::from_raw(200);
        assert_eq!(index.count(hub, Some(Polarity::Tail), None), 80);
        assert_eq!(index.count(hub, Some(Polarity::Head), None), 40);
        assert_eq!(index.incident(hub, Some(Polarity::Tail), None).len(), 80);
    }

    #[test]
    fn kind_filter_reads_only_that_kind() {
        let index = IncidenceIndex::from_claims(&[
            directed_kind(1, 200, 2, "flow"),
            directed_kind(2, 200, 3, "link"),
            directed_kind(3, 200, 4, "flow"),
        ]);
        let hub = NodeId::from_raw(200);
        let flow = Kind::new("flow");
        assert_eq!(index.incident(hub, None, None).len(), 3);
        assert_eq!(index.incident(hub, None, Some(&flow)).len(), 2);
        assert_eq!(
            index.incident(hub, Some(Polarity::Tail), Some(&flow)).len(),
            2
        );
    }

    #[test]
    fn a_kind_change_moves_the_row() {
        let first = directed_kind(1, 2, 3, "flow");
        let second = directed_kind(1, 2, 3, "link").at_revision(RevisionId::legacy(2));
        let index = IncidenceIndex::from_claims(&[first, second]);
        let node = NodeId::from_raw(2);
        assert!(
            index
                .incident(node, None, Some(&Kind::new("flow")))
                .is_empty()
        );
        assert_eq!(
            index.incident(node, None, Some(&Kind::new("link"))).len(),
            1
        );
    }

    #[test]
    fn removal_touches_only_the_claim_s_nodes() {
        let mut index = IncidenceIndex::from_claims(&[directed(1, 2, 3), directed(4, 5, 6)]);
        index.remove_claim(NodeId::from_raw(1));
        assert_eq!(index.count(NodeId::from_raw(2), None, None), 0);
        assert_eq!(index.count(NodeId::from_raw(5), None, None), 1);
    }

    #[test]
    fn a_past_cut_still_sees_the_revision_it_admits() {
        let live = directed(1, 2, 3);
        let dead = live
            .clone()
            .at_revision(RevisionId::legacy(2))
            .with_tombstone(true);
        let index = IncidenceIndex::from_claims(&[live, dead]);
        let rows = index.incident_at(NodeId::from_raw(2), None, None, |_session, revision| {
            revision <= RevisionId::legacy(1)
        });
        assert_eq!(rows.len(), 1);
        assert!(
            index
                .incident_at(NodeId::from_raw(2), None, None, |_session, _revision| true)
                .is_empty()
        );
    }

    #[test]
    fn a_tombstone_drops_that_claims_rows() {
        let live = directed(1, 2, 3);
        let dead = live
            .clone()
            .at_revision(RevisionId::legacy(2))
            .with_tombstone(true);
        let index = IncidenceIndex::from_claims(&[live, dead]);
        assert_eq!(index.count(NodeId::from_raw(2), None, None), 0);
        assert!(
            index
                .incident(NodeId::from_raw(2), None, Some(&Kind::new("flow")))
                .is_empty()
        );
    }
}
