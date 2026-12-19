//! One shard's sealed blocks and live tail, published together.
//!
//! Readers load an `Arc`. New tail claims are appended as their own segment,
//! sharing the previous block list and the sealed id index. The id index is
//! rebuilt only when blocks change (open, seal, compact).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arc_swap::ArcSwap;

use crate::block::SealedBlock;
use crate::claim::Claim;
use crate::id_index::IdIndex;
use crate::ids::{NodeId, SpaceId};
use crate::kind::Kind;
use crate::tags::TagId;

/// Latest-live tag key. Kind is stored so a scoped lookup can filter.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TagIndexKey {
    pub scope: SpaceId,
    pub kind: Kind,
    pub tag: TagId,
    pub value: u64,
}

#[derive(Debug, Clone)]
pub struct ShardView {
    pub blocks: Arc<[SealedBlock]>,
    pub index: Arc<IdIndex>,
    /// Append-only unsealed segments. A publish of new claims pushes one.
    pub segments: Arc<[Arc<[Claim]>]>,
    /// Per-segment `NodeId → offsets`. Point fetch does not scan the tail.
    tail_ids: Arc<[HashMap<NodeId, Vec<u32>>]>,
    /// Highest revision of each id. Rebuilt on open, seal, and compact.
    pub latest: Arc<HashMap<NodeId, Claim>>,
    /// Non-tombstone revisions after the last tombstone.
    pub since_tombstone: Arc<HashMap<NodeId, u64>>,
    /// Every stored revision of each id, including tombstones.
    pub revision_total: Arc<HashMap<NodeId, u64>>,
    /// Latest-live `(scope, kind, TagId, value) → ids`.
    pub tags: Arc<HashMap<TagIndexKey, HashSet<NodeId>>>,
}

impl ShardView {
    pub fn empty() -> Self {
        Self {
            blocks: Arc::from([]),
            index: Arc::new(IdIndex::default()),
            segments: Arc::from([]),
            tail_ids: Arc::from([]),
            latest: Arc::new(HashMap::new()),
            since_tombstone: Arc::new(HashMap::new()),
            revision_total: Arc::new(HashMap::new()),
            tags: Arc::new(HashMap::new()),
        }
    }

    pub fn claims(&self) -> Vec<Claim> {
        let mut out = Vec::new();
        for block in self.blocks.iter() {
            out.extend(block.claims.iter().cloned());
        }
        for segment in self.segments.iter() {
            out.extend(segment.iter().cloned());
        }
        out
    }

    pub fn len(&self) -> usize {
        self.blocks
            .iter()
            .map(|block| block.claims.len())
            .sum::<usize>()
            + self
                .segments
                .iter()
                .map(|segment| segment.len())
                .sum::<usize>()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn tail_len(&self) -> usize {
        self.segments.iter().map(|segment| segment.len()).sum()
    }
}

pub struct ShardViewHandle {
    view: ArcSwap<ShardView>,
}

impl ShardViewHandle {
    pub fn new() -> Self {
        Self {
            view: ArcSwap::from_pointee(ShardView::empty()),
        }
    }

    pub fn load(&self) -> Arc<ShardView> {
        self.view.load_full()
    }

    /// Replace blocks and the sealed id index. The tail becomes one segment.
    pub fn publish_full(&self, blocks: &[SealedBlock], tail: &[Claim]) {
        let segment: Arc<[Claim]> = Arc::from(tail.to_vec());
        let mut all = Vec::new();
        for block in blocks {
            all.extend(block.claims.iter().cloned());
        }
        all.extend(tail.iter().cloned());
        let derived = derive_maps(&all);
        let view = ShardView {
            index: Arc::new(IdIndex::from_blocks(blocks)),
            blocks: Arc::from(blocks.to_vec()),
            tail_ids: if segment.is_empty() {
                Arc::from([])
            } else {
                Arc::from([index_segment(&segment)])
            },
            segments: if segment.is_empty() {
                Arc::from([])
            } else {
                Arc::from([segment])
            },
            latest: Arc::new(derived.latest),
            since_tombstone: Arc::new(derived.since_tombstone),
            revision_total: Arc::new(derived.revision_total),
            tags: Arc::new(derived.tags),
        };
        self.view.store(Arc::new(view));
    }

    /// Publish one new tail segment. Blocks and the sealed id index are shared.
    pub fn append_segment(&self, claims: Vec<Claim>) {
        if claims.is_empty() {
            return;
        }
        let prev = self.view.load_full();
        let segment: Arc<[Claim]> = Arc::from(claims);
        let mut segments = Vec::with_capacity(prev.segments.len() + 1);
        segments.extend(prev.segments.iter().cloned());
        segments.push(Arc::clone(&segment));
        let mut tail_ids = Vec::with_capacity(prev.tail_ids.len() + 1);
        tail_ids.extend(prev.tail_ids.iter().cloned());
        tail_ids.push(index_segment(&segment));
        // Log-structured: merge while the newest run is at least as large as
        // the one before it. Point lookup then probes O(log n) maps, not one
        // map per write group.
        while segments.len() >= 2 {
            let last = segments.len() - 1;
            if segments[last].len() < segments[last - 1].len() {
                break;
            }
            let right = segments.pop().expect("last segment");
            let left = segments.pop().expect("previous segment");
            tail_ids.pop();
            tail_ids.pop();
            let mut merged = Vec::with_capacity(left.len() + right.len());
            merged.extend(left.iter().cloned());
            merged.extend(right.iter().cloned());
            let merged: Arc<[Claim]> = Arc::from(merged);
            tail_ids.push(index_segment(&merged));
            segments.push(merged);
        }
        let mut next = ShardView {
            blocks: Arc::clone(&prev.blocks),
            index: Arc::clone(&prev.index),
            segments: Arc::from(segments),
            tail_ids: Arc::from(tail_ids),
            latest: Arc::clone(&prev.latest),
            since_tombstone: Arc::clone(&prev.since_tombstone),
            revision_total: Arc::clone(&prev.revision_total),
            tags: Arc::clone(&prev.tags),
        };
        refresh_ids(&mut next, &prev, segment.as_ref());
        self.view.store(Arc::new(next));
    }
}

impl Default for ShardViewHandle {
    fn default() -> Self {
        Self::new()
    }
}

fn index_segment(segment: &[Claim]) -> HashMap<NodeId, Vec<u32>> {
    let mut map: HashMap<NodeId, Vec<u32>> = HashMap::new();
    for (offset, claim) in segment.iter().enumerate() {
        map.entry(claim.id())
            .or_default()
            .push(u32::try_from(offset).unwrap_or(u32::MAX));
    }
    map
}

/// Claims for `id` from the sealed id index plus each tail segment's id map.
pub fn claims_for(view: &ShardView, id: NodeId) -> Vec<Claim> {
    let mut out = Vec::new();
    for block_id in view.index.blocks_for(id) {
        if let Some(block) = view.blocks.iter().find(|block| block.id == *block_id) {
            out.extend(
                block
                    .claims
                    .iter()
                    .filter(|claim| claim.id() == id)
                    .cloned(),
            );
        }
    }
    for (segment, ids) in view.segments.iter().zip(view.tail_ids.iter()) {
        if let Some(offsets) = ids.get(&id) {
            for offset in offsets {
                if let Some(claim) = segment.get(*offset as usize) {
                    out.push(claim.clone());
                }
            }
        }
    }
    out
}

struct DerivedMaps {
    latest: HashMap<NodeId, Claim>,
    since_tombstone: HashMap<NodeId, u64>,
    revision_total: HashMap<NodeId, u64>,
    tags: HashMap<TagIndexKey, HashSet<NodeId>>,
}

fn derive_maps(claims: &[Claim]) -> DerivedMaps {
    let mut by_id: HashMap<NodeId, Vec<Claim>> = HashMap::new();
    for claim in claims {
        by_id.entry(claim.id()).or_default().push(claim.clone());
    }
    let mut latest = HashMap::new();
    let mut since_tombstone = HashMap::new();
    let mut revision_total = HashMap::new();
    let mut tags = HashMap::new();
    for (id, mut history) in by_id {
        history.sort_by_key(Claim::revision);
        apply_history(
            id,
            &history,
            &mut latest,
            &mut since_tombstone,
            &mut revision_total,
            &mut tags,
        );
    }
    DerivedMaps {
        latest,
        since_tombstone,
        revision_total,
        tags,
    }
}

fn refresh_ids(next: &mut ShardView, prev: &ShardView, added: &[Claim]) {
    let mut ids: HashSet<NodeId> = HashSet::new();
    for claim in added {
        ids.insert(claim.id());
    }
    let mut latest = (*next.latest).clone();
    let mut since_tombstone = (*next.since_tombstone).clone();
    let mut revision_total = (*next.revision_total).clone();
    let mut tags = (*next.tags).clone();
    for id in ids {
        if let Some(old) = latest.get(&id) {
            unindex_tags(&mut tags, old);
        }
        let mut history = claims_for(prev, id);
        history.extend(added.iter().filter(|claim| claim.id() == id).cloned());
        history.sort_by_key(Claim::revision);
        apply_history(
            id,
            &history,
            &mut latest,
            &mut since_tombstone,
            &mut revision_total,
            &mut tags,
        );
    }
    next.latest = Arc::new(latest);
    next.since_tombstone = Arc::new(since_tombstone);
    next.revision_total = Arc::new(revision_total);
    next.tags = Arc::new(tags);
}

fn apply_history(
    id: NodeId,
    history: &[Claim],
    latest: &mut HashMap<NodeId, Claim>,
    since_tombstone: &mut HashMap<NodeId, u64>,
    revision_total: &mut HashMap<NodeId, u64>,
    tags: &mut HashMap<TagIndexKey, HashSet<NodeId>>,
) {
    revision_total.insert(id, history.len() as u64);
    let mut count = 0u64;
    for claim in history {
        if claim.tombstone() {
            count = 0;
        } else {
            count = count.saturating_add(1);
        }
    }
    since_tombstone.insert(id, count);
    if let Some(claim) = history.last() {
        latest.insert(id, claim.clone());
        index_tags(tags, claim);
    }
}

fn index_tags(tags: &mut HashMap<TagIndexKey, HashSet<NodeId>>, claim: &Claim) {
    if claim.tombstone() {
        return;
    }
    for (tag, value) in claim.tags().iter() {
        tags.entry(TagIndexKey {
            scope: claim.scope(),
            kind: claim.kind().clone(),
            tag,
            value,
        })
        .or_default()
        .insert(claim.id());
    }
}

fn unindex_tags(tags: &mut HashMap<TagIndexKey, HashSet<NodeId>>, claim: &Claim) {
    if claim.tombstone() {
        return;
    }
    for (tag, value) in claim.tags().iter() {
        let key = TagIndexKey {
            scope: claim.scope(),
            kind: claim.kind().clone(),
            tag,
            value,
        };
        if let Some(ids) = tags.get_mut(&key) {
            ids.remove(&claim.id());
            if ids.is_empty() {
                tags.remove(&key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{RevisionId, SpaceId};
    use crate::kind::Kind;
    use crate::live_tail::LiveTail;

    fn claim(id: u128, seq: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("member"),
        )
    }

    #[test]
    fn a_reader_keeps_the_view_it_loaded_across_a_seal() {
        let handle = ShardViewHandle::new();
        let mut tail = LiveTail::default();
        tail.push(claim(1, 1));
        handle.publish_full(&[], tail.claims());
        let held = handle.load();
        assert_eq!(held.len(), 1);
        let block = crate::block::SealedBlock::seal(0, 1, tail.take());
        handle.publish_full(std::slice::from_ref(&block), &[]);
        assert_eq!(held.len(), 1);
        assert_eq!(handle.load().blocks.len(), 1);
        assert_eq!(handle.load().tail_len(), 0);
    }

    #[test]
    fn claims_for_matches_a_full_scan_across_segments_and_a_seal() {
        let handle = ShardViewHandle::new();
        let mut all = Vec::new();
        for batch in 0..6u128 {
            let mut segment = Vec::new();
            for i in 0..15u128 {
                let item = claim((batch * 3 + i) % 11, (batch * 15 + i) as u64);
                segment.push(item.clone());
                all.push(item);
            }
            handle.append_segment(segment);
        }
        assert_scan(&handle.load(), &all);
        let block = crate::block::SealedBlock::seal(0, 1, all.clone());
        handle.publish_full(std::slice::from_ref(&block), &[]);
        handle.append_segment(vec![claim(3, 1_000), claim(3, 1_001)]);
        all.push(claim(3, 1_000));
        all.push(claim(3, 1_001));
        assert_scan(&handle.load(), &all);
    }

    #[test]
    fn tail_segments_stay_logarithmic() {
        let handle = ShardViewHandle::new();
        let mut all = Vec::new();
        for batch in 0..64u128 {
            let mut segment = Vec::new();
            for i in 0..32u128 {
                let item = claim(batch * 32 + i, (batch * 32 + i) as u64);
                segment.push(item.clone());
                all.push(item);
            }
            handle.append_segment(segment);
        }
        let view = handle.load();
        assert_eq!(view.tail_len(), all.len());
        let segments = view.segments.len();
        let bound = (usize::BITS - view.tail_len().leading_zeros()) as usize + 2;
        assert!(
            segments <= bound.max(2),
            "{segments} segments for {} claims",
            view.tail_len()
        );
        assert_scan(&view, &all);
    }

    fn assert_scan(view: &ShardView, all: &[Claim]) {
        for id in 0..12u128 {
            let mut from_index = claims_for(view, NodeId::from_raw(id));
            let mut from_scan: Vec<_> = view
                .claims()
                .into_iter()
                .filter(|claim| claim.id() == NodeId::from_raw(id))
                .collect();
            from_index.sort_by_key(|claim| claim.revision());
            from_scan.sort_by_key(|claim| claim.revision());
            assert_eq!(from_index, from_scan, "id {id}");
            let _ = all;
        }
    }
}
