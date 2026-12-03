//! One shard's sealed blocks and live tail, published together.
//!
//! Readers load an `Arc`. A seal stores a new `Arc`. A reader that already
//! loaded the previous view keeps it; the seal does not take a lock the
//! reader holds.

use std::sync::Arc;

use arc_swap::ArcSwap;

use crate::block::SealedBlock;
use crate::claim::Claim;
use crate::id_index::IdIndex;
use crate::ids::NodeId;
use crate::live_tail::LiveTail;

#[derive(Debug, Clone)]
pub struct ShardView {
    pub blocks: Arc<[SealedBlock]>,
    pub tail: Arc<[Claim]>,
    pub index: Arc<IdIndex>,
}

impl ShardView {
    pub fn empty() -> Self {
        Self {
            blocks: Arc::from([]),
            tail: Arc::from([]),
            index: Arc::new(IdIndex::default()),
        }
    }

    pub fn claims(&self) -> Vec<Claim> {
        let mut out = Vec::new();
        for block in self.blocks.iter() {
            out.extend(block.claims.iter().cloned());
        }
        out.extend(self.tail.iter().cloned());
        out
    }

    pub fn len(&self) -> usize {
        self.blocks
            .iter()
            .map(|block| block.claims.len())
            .sum::<usize>()
            + self.tail.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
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

    pub fn publish(&self, blocks: &[SealedBlock], tail: &LiveTail) {
        let view = ShardView {
            index: Arc::new(IdIndex::from_blocks(blocks)),
            blocks: Arc::from(blocks.to_vec()),
            tail: Arc::from(tail.claims()),
        };
        self.view.store(Arc::new(view));
    }
}

impl Default for ShardViewHandle {
    fn default() -> Self {
        Self::new()
    }
}

/// Claims for `id` from the published index plus the unsealed tail.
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
    out.extend(view.tail.iter().filter(|claim| claim.id() == id).cloned());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{RevisionId, SpaceId};
    use crate::kind::Kind;

    fn claim(id: u128) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("member"),
        )
    }

    #[test]
    fn a_reader_keeps_the_view_it_loaded_across_a_seal() {
        let handle = ShardViewHandle::new();
        let mut tail = LiveTail::default();
        tail.push(claim(1));
        handle.publish(&[], &tail);
        let held = handle.load();
        assert_eq!(held.len(), 1);
        let block = SealedBlock::seal(0, 1, tail.take());
        handle.publish(std::slice::from_ref(&block), &LiveTail::default());
        assert_eq!(held.len(), 1);
        assert_eq!(handle.load().blocks.len(), 1);
        assert!(handle.load().tail.is_empty());
    }
}
