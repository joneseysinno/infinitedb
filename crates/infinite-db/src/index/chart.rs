//! Per-chart trie over asserted place keys. Answers are id-sorted.
//! Block write order is a layout choice and does not change the answer.
//!
//! The trie is maintained as claims are admitted. A query reads that trie
//! instead of building one from every hit in the container. Chart history
//! follows the feed floor: revisions at or below the floor are dropped, and
//! a cut that would need one of those revisions returns BehindRetention.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::shared_vec::SharedVec;
use imbl::{OrdMap, OrdSet};
use infinite_db_vkey::codec;
use infinite_db_vkey::order::{Order, sort_cells};
use infinite_db_vkey::scalar::{intersects_box, prefix_overlap};
use infinite_db_vkey::trie::Trie;
use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::claim::Claim;
use crate::claim_order::ClaimOrder;
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::kind::{SystemKind, SystemKindNames};
use crate::session::VersionVector;
use crate::shard_view::IdSet;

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

/// A place's key as bytes. Shared: a map copies its nodes when a snapshot
/// has them, and every key in them.
type Encoded = Arc<[u8]>;

fn encoded(key: &VectorKey) -> Encoded {
    Arc::from(codec::encode(key))
}

/// Where one revision put a place, `None` when it took it away.
type Placed = (RevisionId, SessionId, Option<Arc<ChartHit>>);

#[derive(Clone, Debug)]
struct ContainerChart {
    /// Live keys only. A re-place or tombstone drops a key once nothing
    /// current still uses it.
    trie: Trie,
    latest: OrdMap<NodeId, Arc<ChartHit>>,
    by_key: OrdMap<Encoded, IdSet>,
    /// Keys retained above the floor. Old cuts answer from this.
    history_trie: Trie,
    ever_by_key: OrdMap<Encoded, IdSet>,
    /// Revisions oldest-first. `None` is a tombstone. The newest shares its
    /// hit with `latest`.
    history: OrdMap<NodeId, SharedVec<Placed>>,
    /// Claims that lost at least one revision to the floor.
    truncated: OrdSet<NodeId>,
    /// Newest revision admitted in this container, per session.
    /// Shared like the maps above: one session per commit is common.
    frontier: OrdMap<u32, RevisionId>,
}

impl ContainerChart {
    fn new() -> Self {
        Self {
            trie: Trie::new(64),
            latest: OrdMap::new(),
            by_key: OrdMap::new(),
            history_trie: Trie::new(64),
            ever_by_key: OrdMap::new(),
            history: OrdMap::new(),
            truncated: OrdSet::new(),
            frontier: OrdMap::new(),
        }
    }
}

fn note_frontier(bucket: &mut ContainerChart, session: SessionId, revision: RevisionId) {
    let newest = bucket.frontier.entry(session.0).or_insert(revision);
    *newest = revision.max(*newest);
}

fn is_tip(bucket: &ContainerChart, admits: &impl Fn(SessionId, RevisionId) -> bool) -> bool {
    // An empty frontier after truncation is not the tip: a past cut may still
    // need a dropped revision. An empty container that never had places is.
    if bucket.frontier.is_empty() {
        return bucket.truncated.is_empty();
    }
    bucket
        .frontier
        .iter()
        .all(|(session, revision)| admits(SessionId(*session), *revision))
}

fn detach_live(bucket: &mut ContainerChart, id: NodeId, key: &VectorKey) {
    let encoded = encoded(key);
    let empty = bucket
        .by_key
        .get_mut(&encoded)
        .map(|ids| {
            ids.remove(&id);
            ids.is_empty()
        })
        .unwrap_or(false);
    if empty {
        bucket.by_key.remove(&encoded);
        bucket.trie.remove(key);
    }
}

#[derive(Clone, Debug, Default)]
pub struct ChartIndex {
    by_container: OrdMap<NodeId, ContainerChart>,
    floor: VersionVector,
    /// Which spelling of `place` this database's chart reads (D-050-61).
    names: SystemKindNames,
    /// Which revision of a place is its latest (D-050-93).
    order: ClaimOrder,
}

/// The container a `place` claim files its subject under (its tail), or
/// `None` for any other claim.
pub fn container_of(claim: &Claim) -> Option<NodeId> {
    container_of_named(claim, SystemKindNames::default())
}

/// [`container_of`] in a database whose system kinds are spelled `names`.
pub fn container_of_named(claim: &Claim, names: SystemKindNames) -> Option<NodeId> {
    if !names.is(claim.kind().as_str(), SystemKind::Place) {
        return None;
    }
    claim
        .endpoints()
        .iter()
        .find(|endpoint| endpoint.polarity() == crate::kind::Polarity::Tail)
        .map(|endpoint| endpoint.node())
}

impl ChartIndex {
    pub fn from_claims(claims: &[Claim]) -> Self {
        Self::from_claims_named(claims, SystemKindNames::default())
    }

    /// A chart of `claims` in a database whose system kinds are spelled
    /// `names` (D-050-61).
    pub fn from_claims_named(claims: &[Claim], names: SystemKindNames) -> Self {
        Self::from_claims_in(claims, names, ClaimOrder::default())
    }

    /// [`Self::from_claims_named`] for claims of a ledger with this `order`.
    pub(crate) fn from_claims_in(
        claims: &[Claim],
        names: SystemKindNames,
        order: ClaimOrder,
    ) -> Self {
        let mut index = Self {
            names,
            order,
            ..Self::default()
        };
        let mut ordered: Vec<&Claim> = claims.iter().collect();
        ordered.sort_by_key(|claim| (claim.id(), claim.revision()));
        for claim in ordered {
            index.admit_one(claim);
        }
        index
    }

    pub fn admit_one(&mut self, claim: &Claim) {
        if !self.names.is(claim.kind().as_str(), SystemKind::Place) {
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
        let bucket = self
            .by_container
            .entry(container)
            .or_insert_with(ContainerChart::new);
        let new_key = if claim.tombstone() {
            None
        } else {
            place_key(claim.payload())
        };
        // Commits can arrive in another order than their stamps. Only the
        // newest stamp moves the live key; an older one is history (D-050-73).
        let newest = bucket
            .history
            .get(&claim.id())
            .and_then(|revisions| revisions.last())
            .is_none_or(|(revision, _, _)| !self.order.is_newer(*revision, claim.revision()));
        let keep_live_key = bucket
            .latest
            .get(&claim.id())
            .is_some_and(|old| new_key.as_ref() == Some(&old.key));
        if newest {
            // The removal runs either way; only the detach depends on the flag.
            if let Some(old) = bucket.latest.remove(&claim.id()) {
                if !keep_live_key {
                    detach_live(bucket, claim.id(), &old.key);
                }
            }
        }
        if claim.tombstone() {
            bucket
                .history
                .entry(claim.id())
                .or_default()
                .insert_once_by((claim.revision(), claim.session(), None), |a, b| {
                    self.order.compare(a.0, b.0)
                });
            note_frontier(bucket, claim.session(), claim.revision());
            return;
        }
        let Some(key) = new_key else {
            return;
        };
        // One chart's keys share a lane count. A key with another count
        // cannot answer this chart's boxes; skip it before touching any
        // map, as the trie would refuse it (M3).
        let expected = bucket
            .history_trie
            .lane_count()
            .or(bucket.trie.lane_count());
        if expected.is_some_and(|lanes| lanes != key.lane_count()) {
            return;
        }
        let subject = claim
            .endpoints()
            .iter()
            .find(|endpoint| endpoint.polarity() == crate::kind::Polarity::Head)
            .map(|endpoint| endpoint.node())
            .unwrap_or(container);
        let hit = Arc::new(ChartHit {
            claim: claim.id(),
            container,
            subject,
            revision: claim.revision(),
            session: claim.session(),
            key,
        });
        let encoded = encoded(&hit.key);
        if !bucket.ever_by_key.contains_key(&encoded) {
            let _ = bucket.history_trie.insert(hit.key.clone());
        }
        bucket
            .ever_by_key
            .entry(encoded.clone())
            .or_default()
            .insert(hit.claim);
        if newest && !keep_live_key {
            let ids = bucket.by_key.entry(encoded).or_default();
            if ids.is_empty() {
                let _ = bucket.trie.insert(hit.key.clone());
            }
            ids.insert(hit.claim);
        }
        bucket
            .history
            .entry(hit.claim)
            .or_default()
            .insert_once_by((hit.revision, hit.session, Some(hit.clone())), |a, b| {
                self.order.compare(a.0, b.0)
            });
        note_frontier(bucket, hit.session, hit.revision);
        if newest {
            bucket.latest.insert(hit.claim, hit);
        }
    }

    /// Drop revisions at or below the floor, then rebuild the tries from what
    /// remains. A cut that would need a dropped revision fails retention.
    pub fn set_floor(&mut self, floor: &VersionVector) {
        let present: Vec<(SessionId, RevisionId)> = self
            .by_container
            .values()
            .flat_map(|bucket| bucket.history.values())
            .flat_map(|revisions| {
                revisions
                    .iter()
                    .map(|(revision, session, _)| (*session, *revision))
            })
            .collect();
        self.floor = floor.materialize(present);
        let floor = &self.floor;
        let containers: Vec<NodeId> = self.by_container.keys().copied().collect();
        for container in containers {
            let Some(bucket) = self.by_container.remove(&container) else {
                continue;
            };
            let mut rebuilt = ContainerChart::new();
            rebuilt.truncated = bucket.truncated;
            for (claim_id, revisions) in bucket.history {
                let mut retained = Vec::new();
                let mut lost = false;
                for (revision, session, hit) in revisions {
                    if floor
                        .get(session)
                        .is_some_and(|floor_rev| revision <= floor_rev)
                    {
                        lost = true;
                        continue;
                    }
                    retained.push((revision, session, hit));
                }
                if lost {
                    rebuilt.truncated.insert(claim_id);
                }
                if retained.is_empty() {
                    continue;
                }
                for (revision, session, hit) in &retained {
                    note_frontier(&mut rebuilt, *session, *revision);
                    if let Some(hit) = hit {
                        let encoded = encoded(&hit.key);
                        if !rebuilt.ever_by_key.contains_key(&encoded) {
                            let _ = rebuilt.history_trie.insert(hit.key.clone());
                        }
                        rebuilt
                            .ever_by_key
                            .entry(encoded)
                            .or_default()
                            .insert(claim_id);
                    }
                }
                // A tombstone in last place means there is no live key.
                if let Some((_, _, Some(hit))) = retained.last() {
                    let encoded = encoded(&hit.key);
                    let ids = rebuilt.by_key.entry(encoded).or_default();
                    if ids.is_empty() {
                        let _ = rebuilt.trie.insert(hit.key.clone());
                    }
                    ids.insert(claim_id);
                    rebuilt.latest.insert(claim_id, hit.clone());
                }
                rebuilt
                    .history
                    .insert(claim_id, retained.into_iter().collect());
            }
            if !rebuilt.history.is_empty()
                || !rebuilt.truncated.is_empty()
                || !rebuilt.frontier.is_empty()
            {
                self.by_container.insert(container, rebuilt);
            }
        }
    }

    pub fn hits(&self) -> Vec<ChartHit> {
        self.by_container
            .values()
            .flat_map(|bucket| bucket.latest.values())
            .map(|hit| ChartHit::clone(hit))
            .collect()
    }

    pub fn keys_by_subject(&self, keep: impl Fn(&ChartHit) -> bool) -> BTreeMap<NodeId, VectorKey> {
        let mut best: BTreeMap<NodeId, (RevisionId, VectorKey)> = BTreeMap::new();
        for hit in self.hits().into_iter().filter(|hit| keep(hit)) {
            best.entry(hit.subject)
                .and_modify(|current| {
                    if self.order.is_newer(hit.revision, current.0) {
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
            .max_by(|a, b| self.order.compare(a.revision, b.revision))
            .map(|hit| hit.key.clone())
    }

    pub fn cell_candidates(&self, container: NodeId, cell: &VectorKey) -> Vec<ChartHit> {
        let Some(bucket) = self.by_container.get(&container) else {
            return Vec::new();
        };
        self.candidates_from(bucket, cell, |hit| bucket.latest.contains_key(&hit.claim))
    }

    /// Candidates whose latest admitted revision overlaps `cell`.
    ///
    /// `Err` when the cut would need a revision the floor already dropped.
    pub fn cell_candidates_at(
        &self,
        container: NodeId,
        cell: &VectorKey,
        admits: impl Fn(SessionId, RevisionId) -> bool,
    ) -> Result<Vec<ChartHit>, VersionVector> {
        let Some(bucket) = self.by_container.get(&container) else {
            self.ensure_cut_retained(&ContainerChart::new(), &admits)?;
            return Ok(Vec::new());
        };
        if is_tip(bucket, &admits) {
            return Ok(self.cell_candidates(container, cell));
        }
        self.ensure_cut_retained(bucket, &admits)?;
        let mut ids = Vec::new();
        for key in bucket.history_trie.candidates(cell) {
            if let Some(claims) = bucket.ever_by_key.get(&encoded(&key)) {
                ids.extend(claims.iter().copied());
            }
        }
        ids.sort();
        ids.dedup();
        let mut out = Vec::new();
        for id in ids {
            let Some(revisions) = bucket.history.get(&id) else {
                continue;
            };
            let Some((revision, _session, hit)) = revisions
                .iter()
                .rev()
                .find(|(revision, session, _)| admits(*session, *revision))
            else {
                continue;
            };
            if let Some(hit) = hit {
                if hit.revision == *revision && prefix_overlap(cell, &hit.key) {
                    out.push(ChartHit::clone(hit));
                }
            }
        }
        out.sort_by_key(|hit| hit.claim);
        Ok(out)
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
            let Some(ids) = bucket.by_key.get(&encoded(&key)) else {
                continue;
            };
            for id in ids {
                let Some(hit) = bucket.latest.get(id) else {
                    continue;
                };
                if keep(hit) && prefix_overlap(cell, &hit.key) {
                    out.push(ChartHit::clone(hit));
                }
            }
        }
        out.sort_by_key(|hit| hit.claim);
        out.dedup_by(|left, right| left.claim == right.claim);
        out
    }

    pub fn box_candidates(&self, container: NodeId, region: &BoxQuery) -> Vec<ChartHit> {
        let Some(bucket) = self.by_container.get(&container) else {
            return Vec::new();
        };
        let mut out: Vec<ChartHit> = match few_in(&bucket.trie, region, bucket.latest.len()) {
            Some(keys) => keys
                .iter()
                .filter_map(|key| bucket.by_key.get(&encoded(key)))
                .flat_map(|ids| ids.iter())
                .filter_map(|id| bucket.latest.get(id))
                .map(|hit| ChartHit::clone(hit))
                .collect(),
            None => bucket
                .latest
                .values()
                .filter(|hit| intersects_box(&hit.key, region))
                .map(|hit| ChartHit::clone(hit))
                .collect(),
        };
        out.sort_by_key(|hit| hit.claim);
        out
    }

    pub fn box_candidates_at(
        &self,
        container: NodeId,
        region: &BoxQuery,
        admits: impl Fn(SessionId, RevisionId) -> bool,
    ) -> Result<Vec<ChartHit>, VersionVector> {
        let Some(bucket) = self.by_container.get(&container) else {
            self.ensure_cut_retained(&ContainerChart::new(), &admits)?;
            return Ok(Vec::new());
        };
        if is_tip(bucket, &admits) {
            return Ok(self.box_candidates(container, region));
        }
        self.ensure_cut_retained(bucket, &admits)?;
        let ids = few_in(&bucket.history_trie, region, bucket.history.len()).map(|keys| {
            let mut ids: Vec<NodeId> = keys
                .iter()
                .filter_map(|key| bucket.ever_by_key.get(&encoded(key)))
                .flat_map(|ids| ids.iter().copied())
                .collect();
            ids.sort_unstable();
            ids.dedup();
            ids
        });
        let histories: Vec<_> = match &ids {
            Some(ids) => ids.iter().filter_map(|id| bucket.history.get(id)).collect(),
            None => bucket.history.values().collect(),
        };
        let mut out = Vec::new();
        for revisions in histories {
            let Some((_, _, hit)) = revisions
                .iter()
                .rev()
                .find(|(revision, session, _)| admits(*session, *revision))
            else {
                continue;
            };
            if let Some(hit) = hit {
                if intersects_box(&hit.key, region) {
                    out.push(ChartHit::clone(hit));
                }
            }
        }
        out.sort_by_key(|hit| hit.claim);
        Ok(out)
    }

    /// Block write order. The query answer stays id-sorted either way.
    pub fn block_order(
        &self,
        container: NodeId,
        order: Order,
        keep: impl Fn(&ChartHit) -> bool,
    ) -> Vec<VectorKey> {
        let mut keys: Vec<VectorKey> = self
            .by_container
            .get(&container)
            .into_iter()
            .flat_map(|bucket| bucket.latest.values())
            .filter(|hit| keep(hit))
            .map(|hit| hit.key.clone())
            .collect();
        sort_cells(&mut keys, order);
        keys
    }

    /// A non-tip cut that sits behind the floor, or that overlaps the pruned
    /// zone while this container lost history, cannot be answered exactly.
    fn ensure_cut_retained(
        &self,
        bucket: &ContainerChart,
        admits: &impl Fn(SessionId, RevisionId) -> bool,
    ) -> Result<(), VersionVector> {
        if self.floor.is_empty() {
            return Ok(());
        }
        let mut overlaps_pruned = false;
        for (session, floor_rev) in self.floor.iter() {
            // A vector cut that never names this session cannot see its claims.
            if !admits(*session, RevisionId::ZERO) && !admits(*session, *floor_rev) {
                continue;
            }
            if !admits(*session, *floor_rev) {
                return Err(self.floor.clone());
            }
            overlaps_pruned = true;
        }
        if overlaps_pruned && !bucket.truncated.is_empty() {
            return Err(self.floor.clone());
        }
        Ok(())
    }
}

/// The keys of `trie` that meet the box, when it is worth looking up each:
/// for a large part of `places`, reading all of them is faster.
fn few_in(trie: &Trie, region: &BoxQuery, places: usize) -> Option<Vec<VectorKey>> {
    trie.candidates_in(region, places / 8)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claim::Endpoint;
    use crate::ids::SpaceId;
    use crate::kind::{Directionality, Kind, Polarity, Role};

    fn bits(value: u16) -> Vec<bool> {
        (0..8)
            .rev()
            .map(|shift| ((value >> shift) & 1) == 1)
            .collect()
    }

    fn point(xs: u16, ys: u16, zs: u16) -> VectorKey {
        VectorKey::new(vec![
            infinite_db_vkey::key::Lane::from_bools(&bits(xs), true),
            infinite_db_vkey::key::Lane::from_bools(&bits(ys), true),
            infinite_db_vkey::key::Lane::from_bools(&bits(zs), true),
        ])
    }

    fn place(id: u128, key: &VectorKey) -> Claim {
        let mut payload = vec![1];
        payload.extend_from_slice(&3u16.to_le_bytes());
        payload.extend_from_slice(&codec::encode(key));
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(id as u64),
            SpaceId(1),
            Kind::new(crate::kind::KIND_PLACE),
        )
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("container"), NodeId::from_raw(1))
                .with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("child"), NodeId::from_raw(id + 10_000))
                .with_polarity(Polarity::Head),
        ])
        .with_payload(payload)
    }

    #[test]
    fn a_second_revision_at_the_same_key_does_not_grow_the_ever_list() {
        let key = point(1, 2, 3);
        let first = place(1, &key);
        let second = first.clone().at_revision(RevisionId::legacy(2));
        let mut index = ChartIndex::from_claims(&[first]);
        index.admit_one(&second);
        let bucket = index.by_container.values().next().unwrap();
        assert_eq!(bucket.ever_by_key[&encoded(&key)].len(), 1);
    }

    #[test]
    fn distinct_claims_on_one_key_all_stay_in_the_ever_list() {
        let key = point(1, 2, 3);
        let index = ChartIndex::from_claims(&[place(1, &key), place(2, &key)]);
        let bucket = index.by_container.values().next().unwrap();
        assert_eq!(bucket.ever_by_key[&encoded(&key)].len(), 2);
    }

    #[test]
    fn rebuilding_above_the_floor_keeps_one_ever_row_per_claim() {
        let key = point(4, 5, 6);
        let first = place(1, &key);
        let second = first.clone().at_revision(RevisionId::legacy(99));
        let mut index = ChartIndex::from_claims(&[first, second.clone()]);
        let mut floor = VersionVector::default();
        floor.insert(second.session(), RevisionId::ZERO);
        index.set_floor(&floor);
        let bucket = index.by_container.values().next().unwrap();
        assert_eq!(bucket.ever_by_key[&encoded(&key)].len(), 1);
    }

    #[test]
    fn four_thousand_places_keep_duplicate_cell_hits() {
        let selective = point(0, 0, 0);
        let mut claims = Vec::with_capacity(4_096);
        for index in 0..4_096u128 {
            let key = if index % 8 == 0 {
                selective.clone()
            } else {
                point(
                    (index as u16) % 200,
                    (index as u16) / 3,
                    (index as u16) % 17 + 1,
                )
            };
            claims.push(place(index + 1, &key));
        }
        let index = ChartIndex::from_claims(&claims);
        let hits = index.cell_candidates(NodeId::from_raw(1), &selective);
        assert_eq!(hits.len(), 512, "got {}", hits.len());
    }
}
