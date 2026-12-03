//! One shard's sealed blocks and live tail, published together.
//!
//! Readers load an `Arc`. New tail claims are appended as their own segment,
//! sharing the previous block list and the sealed id index. The id index is
//! rebuilt only when blocks change (open, seal, compact).

use std::collections::HashMap;
use std::sync::Arc;

use arc_swap::ArcSwap;

use crate::block::SealedBlock;
use crate::claim::Claim;
use crate::id_index::IdIndex;
use crate::ids::NodeId;

#[derive(Debug, Clone)]
pub struct ShardView {
    pub blocks: Arc<[SealedBlock]>,
    pub index: Arc<IdIndex>,
    /// Append-only unsealed segments. A publish of new claims pushes one.
    pub segments: Arc<[Arc<[Claim]>]>,
    /// Per-segment `NodeId → offsets`. Point fetch does not scan the tail.
    tail_ids: Arc<[HashMap<NodeId, Vec<u32>>]>,
}

impl ShardView {
    pub fn empty() -> Self {
        Self {
            blocks: Arc::from([]),
            index: Arc::new(IdIndex::default()),
            segments: Arc::from([]),
            tail_ids: Arc::from([]),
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
        let view = ShardView {
            index: Arc::new(IdIndex::from_blocks(blocks)),
            blocks: Arc::from(blocks.to_vec()),
            tail_ids: Arc::from([index_segment(&segment)]),
            segments: if segment.is_empty() {
                Arc::from([])
            } else {
                Arc::from([segment])
            },
        };
        if view.segments.is_empty() {
            let view = ShardView {
                tail_ids: Arc::from([]),
                ..view
            };
            self.view.store(Arc::new(view));
            return;
        }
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
        let view = ShardView {
            blocks: Arc::clone(&prev.blocks),
            index: Arc::clone(&prev.index),
            segments: Arc::from(segments),
            tail_ids: Arc::from(tail_ids),
        };
        self.view.store(Arc::new(view));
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
