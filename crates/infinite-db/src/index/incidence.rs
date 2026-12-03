//! `NodeId → (claim id, polarity)` for the latest live revision of each claim.

use std::collections::BTreeMap;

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
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IncidenceIndex {
    by_node: BTreeMap<NodeId, Vec<IncidenceRow>>,
}

impl IncidenceIndex {
    pub fn from_claims(claims: &[Claim]) -> Self {
        let mut index = Self::default();
        for claim in latest_live(claims) {
            index.insert_claim(claim);
        }
        index
    }

    pub fn record(&mut self, row: IncidenceRow) {
        self.by_node.entry(row.node).or_default().push(row);
    }

    pub fn admit_one(&mut self, claim: &Claim) {
        self.remove_claim(claim.id());
        if !claim.tombstone() {
            self.insert_claim(claim);
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &IncidenceRow> {
        self.by_node.values().flat_map(|rows| rows.iter())
    }

    pub fn incident(&self, node: NodeId, polarity: Option<Polarity>) -> Vec<IncidenceRow> {
        self.by_node
            .get(&node)
            .into_iter()
            .flatten()
            .filter(|row| polarity.is_none_or(|want| row.polarity == want))
            .cloned()
            .collect()
    }

    pub fn count(&self, node: NodeId, polarity: Option<Polarity>) -> usize {
        self.incident(node, polarity).len()
    }

    fn insert_claim(&mut self, claim: &Claim) {
        for endpoint in claim.endpoints() {
            self.by_node
                .entry(endpoint.node())
                .or_default()
                .push(IncidenceRow {
                    node: endpoint.node(),
                    claim: claim.id(),
                    polarity: endpoint.polarity(),
                    space: claim.scope(),
                    revision: claim.revision(),
                });
        }
    }

    fn remove_claim(&mut self, id: NodeId) {
        for rows in self.by_node.values_mut() {
            rows.retain(|row| row.claim != id);
        }
        self.by_node.retain(|_, rows| !rows.is_empty());
    }
}

fn latest_live(claims: &[Claim]) -> Vec<&Claim> {
    let mut latest: BTreeMap<NodeId, &Claim> = BTreeMap::new();
    for claim in claims {
        latest
            .entry(claim.id())
            .and_modify(|current| {
                if claim.revision() > current.revision() {
                    *current = claim;
                }
            })
            .or_insert(claim);
    }
    latest
        .into_values()
        .filter(|claim| !claim.tombstone())
        .collect()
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
