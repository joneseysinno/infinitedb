//! Per-chart trie over asserted place keys. Answers are id-sorted.
//! Block write order is a layout choice and does not change the answer.

use std::collections::BTreeMap;

use infinite_db_vkey::order::{Order, sort_cells};
use infinite_db_vkey::scalar::{intersects_box, prefix_overlap};
use infinite_db_vkey::trie::Trie;
use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::claim::Claim;
use crate::ids::NodeId;
use crate::kind::KIND_PLACE;

#[derive(Debug, Clone)]
pub struct ChartHit {
    pub claim: NodeId,
    pub container: NodeId,
    /// The placed node (the head). Judgment lookup joins on this.
    pub subject: NodeId,
    pub revision: crate::ids::RevisionId,
    pub key: VectorKey,
}

#[derive(Clone, Debug, Default)]
pub struct ChartIndex {
    by_container: BTreeMap<NodeId, Vec<ChartHit>>,
}

impl ChartIndex {
    pub fn from_claims(claims: &[Claim]) -> Self {
        let mut index = Self::default();
        for claim in claims {
            index.admit_one(claim);
        }
        index
    }

    pub fn admit_one(&mut self, claim: &Claim) {
        if claim.kind().as_str() != KIND_PLACE {
            return;
        }
        let Some(container) = claim
            .endpoints()
            .iter()
            .find(|endpoint| endpoint.polarity() == crate::kind::Polarity::Tail)
            .map(|endpoint| endpoint.node())
        else {
            return;
        };
        let bucket = self.by_container.entry(container).or_default();
        bucket.retain(|hit| hit.claim != claim.id());
        if claim.tombstone() {
            return;
        }
        let Some(key) = place_key(claim.payload()) else {
            return;
        };
        let subject = claim
            .endpoints()
            .iter()
            .find(|endpoint| endpoint.polarity() == crate::kind::Polarity::Head)
            .map(|endpoint| endpoint.node())
            .unwrap_or(container);
        bucket.push(ChartHit {
            claim: claim.id(),
            container,
            subject,
            revision: claim.revision(),
            key,
        });
    }

    pub fn hits(&self) -> Vec<ChartHit> {
        self.by_container.values().flatten().cloned().collect()
    }

    pub fn keys_by_subject(&self) -> std::collections::BTreeMap<NodeId, VectorKey> {
        let mut best: std::collections::BTreeMap<NodeId, (crate::ids::RevisionId, VectorKey)> =
            std::collections::BTreeMap::new();
        for hit in self.hits() {
            best.entry(hit.subject)
                .and_modify(|current| {
                    if hit.revision > current.0 {
                        *current = (hit.revision, hit.key.clone());
                    }
                })
                .or_insert_with(|| (hit.revision, hit.key.clone()));
        }
        best.into_iter()
            .map(|(node, (_, key))| (node, key))
            .collect()
    }

    /// Latest asserted key for a placed node, across containers.
    pub fn key_for(&self, subject: NodeId) -> Option<VectorKey> {
        self.by_container
            .values()
            .flatten()
            .filter(|hit| hit.subject == subject)
            .max_by_key(|hit| hit.revision)
            .map(|hit| hit.key.clone())
    }

    pub fn cell_candidates(&self, container: NodeId, cell: &VectorKey) -> Vec<ChartHit> {
        let Some(hits) = self.by_container.get(&container) else {
            return Vec::new();
        };
        let mut trie = Trie::new(1_024);
        for hit in hits {
            trie.insert(hit.key.clone());
        }
        let found = trie.candidates(cell);
        let mut out: Vec<ChartHit> = hits
            .iter()
            .filter(|hit| {
                found.iter().any(|key| key == &hit.key)
                    && (prefix_overlap(cell, &hit.key) || prefix_overlap(&hit.key, cell))
            })
            .cloned()
            .collect();
        out.sort_by_key(|hit| hit.claim);
        out
    }

    pub fn box_candidates(&self, container: NodeId, region: &BoxQuery) -> Vec<ChartHit> {
        let mut out: Vec<ChartHit> = self
            .by_container
            .get(&container)
            .into_iter()
            .flatten()
            .filter(|hit| intersects_box(&hit.key, region))
            .cloned()
            .collect();
        out.sort_by_key(|hit| hit.claim);
        out
    }

    /// Block write order. The query answer stays id-sorted either way.
    pub fn block_order(&self, container: NodeId, order: Order) -> Vec<VectorKey> {
        let mut keys: Vec<VectorKey> = self
            .by_container
            .get(&container)
            .into_iter()
            .flatten()
            .map(|hit| hit.key.clone())
            .collect();
        sort_cells(&mut keys, order);
        keys
    }
}

/// A place payload is `1u8`, the lane count, then the vector-key encoding.
pub fn place_key(payload: &[u8]) -> Option<VectorKey> {
    if payload.first().copied() == Some(1) && payload.len() > 3 {
        return infinite_db_vkey::codec::decode(&payload[3..]).ok();
    }
    infinite_db_vkey::codec::decode(payload).ok()
}

pub fn encode_place_key(lanes: u16, key: &VectorKey) -> Vec<u8> {
    let mut out = vec![1];
    out.extend_from_slice(&lanes.to_le_bytes());
    out.extend_from_slice(&infinite_db_vkey::codec::encode(key));
    out
}
