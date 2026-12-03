//! Per-chart trie over asserted place keys. Answers are id-sorted.
//! Block write order is a layout choice and does not change the answer.
//!
//! The trie is maintained as claims are admitted. A query reads that trie
//! instead of building one from every hit in the container.

use std::collections::{BTreeMap, BTreeSet};

use infinite_db_vkey::codec;
use infinite_db_vkey::order::{Order, sort_cells};
use infinite_db_vkey::scalar::{intersects_box, prefix_overlap};
use infinite_db_vkey::trie::Trie;
use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::kind::KIND_PLACE;

#[derive(Debug, Clone)]
pub struct ChartHit {
    pub claim: NodeId,
    pub container: NodeId,
    /// The placed node (the head). Judgment lookup joins on this.
    pub subject: NodeId,
    pub revision: RevisionId,
    pub session: SessionId,
    pub key: VectorKey,
}

#[derive(Clone, Debug)]
struct ContainerChart {
    trie: Trie,
    latest: BTreeMap<NodeId, ChartHit>,
    by_key: BTreeMap<Vec<u8>, Vec<NodeId>>,
    known: BTreeSet<Vec<u8>>,
    /// Revisions oldest-first. `None` is a tombstone.
    history: BTreeMap<NodeId, Vec<(RevisionId, SessionId, Option<ChartHit>)>>,
}

impl ContainerChart {
    fn new() -> Self {
        Self {
            trie: Trie::new(64),
            latest: BTreeMap::new(),
            by_key: BTreeMap::new(),
            known: BTreeSet::new(),
            history: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ChartIndex {
    by_container: BTreeMap<NodeId, ContainerChart>,
}

impl ChartIndex {
    pub fn from_claims(claims: &[Claim]) -> Self {
        let mut index = Self::default();
        let mut ordered: Vec<&Claim> = claims.iter().collect();
        ordered.sort_by_key(|claim| (claim.id(), claim.revision()));
        for claim in ordered {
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
        let bucket = self.by_container.entry(container).or_insert_with(ContainerChart::new);
        if let Some(old) = bucket.latest.remove(&claim.id()) {
            let encoded = codec::encode(&old.key);
            if let Some(ids) = bucket.by_key.get_mut(&encoded) {
                ids.retain(|id| *id != claim.id());
            }
        }
        if claim.tombstone() {
            bucket.history.entry(claim.id()).or_default().push((
                claim.revision(),
                claim.session(),
                None,
            ));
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
        let hit = ChartHit {
            claim: claim.id(),
            container,
            subject,
            revision: claim.revision(),
            session: claim.session(),
            key,
        };
        let encoded = codec::encode(&hit.key);
        if bucket.known.insert(encoded.clone()) {
            bucket.trie.insert(hit.key.clone());
        }
        bucket
            .by_key
            .entry(encoded)
            .or_default()
            .push(hit.claim);
        bucket
            .history
            .entry(hit.claim)
            .or_default()
            .push((hit.revision, hit.session, Some(hit.clone())));
        bucket.latest.insert(hit.claim, hit);
    }

    pub fn hits(&self) -> Vec<ChartHit> {
        self.by_container
            .values()
            .flat_map(|bucket| bucket.latest.values().cloned())
            .collect()
    }

    pub fn keys_by_subject(&self) -> BTreeMap<NodeId, VectorKey> {
        let mut best: BTreeMap<NodeId, (RevisionId, VectorKey)> = BTreeMap::new();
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
            .flat_map(|bucket| bucket.latest.values())
            .filter(|hit| hit.subject == subject)
            .max_by_key(|hit| hit.revision)
            .map(|hit| hit.key.clone())
    }

    pub fn cell_candidates(&self, container: NodeId, cell: &VectorKey) -> Vec<ChartHit> {
        let Some(bucket) = self.by_container.get(&container) else {
            return Vec::new();
        };
        self.candidates_from(bucket, cell, |hit| bucket.latest.contains_key(&hit.claim))
    }

    /// Candidates whose latest admitted revision overlaps `cell`.
    pub fn cell_candidates_at(
        &self,
        container: NodeId,
        cell: &VectorKey,
        admits: impl Fn(SessionId, RevisionId) -> bool,
    ) -> Vec<ChartHit> {
        let Some(bucket) = self.by_container.get(&container) else {
            return Vec::new();
        };
        let tip = bucket
            .latest
            .values()
            .all(|hit| admits(hit.session, hit.revision))
            && bucket.history.values().all(|revs| {
                revs.last()
                    .is_none_or(|(revision, session, hit)| hit.is_some() && admits(*session, *revision))
            });
        if tip {
            return self.cell_candidates(container, cell);
        }
        let mut visible: Vec<ChartHit> = Vec::new();
        for revisions in bucket.history.values() {
            let Some((revision, _session, hit)) = revisions
                .iter()
                .rev()
                .find(|(revision, session, _)| admits(*session, *revision))
            else {
                continue;
            };
            if hit.as_ref().is_some_and(|hit| hit.revision == *revision) {
                visible.push(hit.clone().unwrap());
            }
        }
        let mut out: Vec<ChartHit> = visible
            .into_iter()
            .filter(|hit| prefix_overlap(cell, &hit.key) || prefix_overlap(&hit.key, cell))
            .collect();
        out.sort_by_key(|hit| hit.claim);
        out
    }

    fn candidates_from(
        &self,
        bucket: &ContainerChart,
        cell: &VectorKey,
        keep: impl Fn(&ChartHit) -> bool,
    ) -> Vec<ChartHit> {
        let found = bucket.trie.candidates(cell);
        let mut out = Vec::new();
        for key in found {
            let Some(ids) = bucket.by_key.get(&codec::encode(&key)) else {
                continue;
            };
            for id in ids {
                let Some(hit) = bucket.latest.get(id) else {
                    continue;
                };
                if keep(hit) && (prefix_overlap(cell, &hit.key) || prefix_overlap(&hit.key, cell))
                {
                    out.push(hit.clone());
                }
            }
        }
        out.sort_by_key(|hit| hit.claim);
        out.dedup_by(|left, right| left.claim == right.claim);
        out
    }

    pub fn box_candidates(&self, container: NodeId, region: &BoxQuery) -> Vec<ChartHit> {
        let mut out: Vec<ChartHit> = self
            .by_container
            .get(&container)
            .into_iter()
            .flat_map(|bucket| bucket.latest.values())
            .filter(|hit| intersects_box(&hit.key, region))
            .cloned()
            .collect();
        out.sort_by_key(|hit| hit.claim);
        out
    }

    pub fn box_candidates_at(
        &self,
        container: NodeId,
        region: &BoxQuery,
        admits: impl Fn(SessionId, RevisionId) -> bool,
    ) -> Vec<ChartHit> {
        let Some(bucket) = self.by_container.get(&container) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for revisions in bucket.history.values() {
            let Some((_, _, hit)) = revisions
                .iter()
                .rev()
                .find(|(revision, session, _)| admits(*session, *revision))
            else {
                continue;
            };
            if let Some(hit) = hit.clone()
                && intersects_box(&hit.key, region)
            {
                out.push(hit);
            }
        }
        out.sort_by_key(|hit| hit.claim);
        out
    }

    /// Block write order. The query answer stays id-sorted either way.
    pub fn block_order(&self, container: NodeId, order: Order) -> Vec<VectorKey> {
        let mut keys: Vec<VectorKey> = self
            .by_container
            .get(&container)
            .into_iter()
            .flat_map(|bucket| bucket.latest.values())
            .map(|hit| hit.key.clone())
            .collect();
        sort_cells(&mut keys, order);
        keys
    }
}

/// A place payload is `1u8`, the lane count, then the vector-key encoding.
pub fn place_key(payload: &[u8]) -> Option<VectorKey> {
    if payload.first().copied() == Some(1) && payload.len() > 3 {
        return codec::decode(&payload[3..]).ok();
    }
    codec::decode(payload).ok()
}

pub fn encode_place_key(lanes: u16, key: &VectorKey) -> Vec<u8> {
    let mut out = vec![1];
    out.extend_from_slice(&lanes.to_le_bytes());
    out.extend_from_slice(&codec::encode(key));
    out
}
