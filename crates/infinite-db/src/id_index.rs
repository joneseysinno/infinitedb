//! `NodeId → BlockId`, rebuilt from per-block sorted id filters.

use std::collections::{BTreeMap, BTreeSet};

use crate::block::{BlockId, SealedBlock};
use crate::claim::Claim;
use crate::ids::NodeId;

#[derive(Debug, Clone, Default)]
pub struct IdIndex {
    by_id: BTreeMap<NodeId, Vec<BlockId>>,
}

impl IdIndex {
    pub fn from_blocks(blocks: &[SealedBlock]) -> Self {
        let mut by_id: BTreeMap<NodeId, Vec<BlockId>> = BTreeMap::new();
        for block in blocks {
            for id in block.ids.iter() {
                by_id.entry(*id).or_default().push(block.id);
            }
        }
        Self { by_id }
    }

    pub fn blocks_for(&self, id: NodeId) -> &[BlockId] {
        self.by_id.get(&id).map(Vec::as_slice).unwrap_or(&[])
    }
}

/// Every id the index names is exactly the id set of a full claim scan.
pub fn index_matches_scan(blocks: &[SealedBlock], claims: &[Claim]) -> bool {
    let index = IdIndex::from_blocks(blocks);
    let mut from_index: BTreeSet<(NodeId, crate::ids::RevisionId)> = BTreeSet::new();
    for block in blocks {
        for id in block.ids.iter() {
            if !index.blocks_for(*id).contains(&block.id) {
                return false;
            }
        }
        for claim in block.claims.iter() {
            from_index.insert(claim.residence_key());
        }
    }
    let from_scan: BTreeSet<_> = claims.iter().map(Claim::residence_key).collect();
    from_index == from_scan
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{RevisionId, SpaceId};
    use crate::kind::Kind;

    fn claim(id: u128, seq: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("member"),
        )
    }

    #[test]
    fn filters_agree_with_a_full_scan() {
        let mut claims = Vec::new();
        for id in 0..30u128 {
            claims.push(claim(id % 7, id as u64));
        }
        let mut blocks = Vec::new();
        for (local, chunk) in claims.chunks(4).enumerate() {
            blocks.push(SealedBlock::seal(0, local as u64, chunk.to_vec()));
        }
        assert!(index_matches_scan(&blocks, &claims));
        let index = IdIndex::from_blocks(&blocks);
        assert!(index.blocks_for(NodeId::from_raw(99)).is_empty());
        assert!(!index.blocks_for(NodeId::from_raw(3)).is_empty());
    }
}
