//! `NodeId → (claim id, polarity)` for the latest live revision of each claim.

use std::collections::BTreeMap;

use super::shared_vec::SharedVec;
use imbl::OrdMap;

use crate::claim::Claim;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::Polarity;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncidenceRow {
    pub node: NodeId,
    pub claim: NodeId,
    pub polarity: Polarity,
    pub space: SpaceId,
    pub revision: RevisionId,
    pub session: crate::hlc::SessionId,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IncidenceIndex {
    by_node: OrdMap<NodeId, SharedVec<IncidenceRow>>,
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
        self.by_node.entry(row.node).or_default().push_back(row);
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
        admits: impl Fn(crate::hlc::SessionId, RevisionId) -> bool,
    ) -> Vec<IncidenceRow> {
        let Some(rows) = self.by_node.get(&node) else {
            return Vec::new();
        };
        let mut chosen: BTreeMap<NodeId, RevisionId> = BTreeMap::new();
        for row in rows.iter() {
            if chosen.contains_key(&row.claim) {
                continue;
            }
            let Some(visible) = self.latest_admitted(row.claim, &admits) else {
                continue;
            };
            chosen.insert(row.claim, visible);
        }
        rows.iter()
            .filter(|row| chosen.get(&row.claim) == Some(&row.revision))
            .filter(|row| polarity.is_none_or(|want| row.polarity == want))
            .cloned()
            .collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = &IncidenceRow> {
        self.by_node.values().flat_map(|rows| rows.iter())
    }

    pub fn incident(&self, node: NodeId, polarity: Option<Polarity>) -> Vec<IncidenceRow> {
        self.by_node
            .get(&node)
            .into_iter()
            .flat_map(|rows| rows.iter())
            .filter(|row| self.latest_live(row.claim) == Some(row.revision))
            .filter(|row| polarity.is_none_or(|want| row.polarity == want))
            .cloned()
            .collect()
    }

    pub fn count(&self, node: NodeId, polarity: Option<Polarity>) -> usize {
        self.incident(node, polarity).len()
    }

    fn insert_claim(&mut self, claim: &Claim) {
        for endpoint in claim.endpoints() {
            let node = endpoint.node();
            self.by_node
                .entry(node)
                .or_default()
                .push_back(IncidenceRow {
                    node,
                    claim: claim.id(),
                    polarity: endpoint.polarity(),
                    space: claim.scope(),
                    revision: claim.revision(),
                    session: claim.session(),
                });
            let nodes = self.by_claim.entry(claim.id()).or_default();
            if !nodes.contains(&node) {
                nodes.push(node);
            }
        }
    }

    fn latest_live(&self, id: NodeId) -> Option<RevisionId> {
        let (revision, _session, tombstone) = self.revisions.get(&id)?.last()?;
        if *tombstone { None } else { Some(*revision) }
    }

    fn latest_admitted(
        &self,
        id: NodeId,
        admits: &impl Fn(crate::hlc::SessionId, RevisionId) -> bool,
    ) -> Option<RevisionId> {
        let (revision, _session, tombstone) = self
            .revisions
            .get(&id)?
            .iter()
            .rev()
            .find(|(revision, session, _)| admits(*session, *revision))?;
        if *tombstone { None } else { Some(*revision) }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    fn remove_claim(&mut self, id: NodeId) {
        let Some(nodes) = self.by_claim.remove(&id) else {
            return;
        };
        for node in nodes {
            let Some(rows) = self.by_node.get_mut(&node) else {
                continue;
            };
            rows.retain(|row| row.claim != id);
            if rows.is_empty() {
                self.by_node.remove(&node);
            }
        }
        self.revisions.remove(&id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claim::Endpoint;
    use crate::kind::{Directionality, Kind, Role};

    fn directed(id: u128, tail: u128, head: u128) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("flow"),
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
        assert_eq!(index.count(hub, Some(Polarity::Tail)), 80);
        assert_eq!(index.count(hub, Some(Polarity::Head)), 40);
        assert_eq!(index.incident(hub, Some(Polarity::Tail)).len(), 80);
    }

    #[test]
    fn removal_touches_only_the_claim_s_nodes() {
        let mut index = IncidenceIndex::from_claims(&[directed(1, 2, 3), directed(4, 5, 6)]);
        index.remove_claim(NodeId::from_raw(1));
        assert_eq!(index.count(NodeId::from_raw(2), None), 0);
        assert_eq!(index.count(NodeId::from_raw(5), None), 1);
    }

    #[test]
    fn a_past_cut_still_sees_the_revision_it_admits() {
        let live = directed(1, 2, 3);
        let dead = live
            .clone()
            .at_revision(RevisionId::legacy(2))
            .with_tombstone(true);
        let index = IncidenceIndex::from_claims(&[live, dead]);
        let rows = index.incident_at(NodeId::from_raw(2), None, |_session, revision| {
            revision <= RevisionId::legacy(1)
        });
        assert_eq!(rows.len(), 1);
        assert!(
            index
                .incident_at(NodeId::from_raw(2), None, |_session, _revision| true)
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
        assert_eq!(index.count(NodeId::from_raw(2), None), 0);
    }
}
