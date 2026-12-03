//! Block-granular compaction (D-ID7).
//!
//! A block is kept or dropped whole. `KeepAll` rewrites every claim into new
//! blocks. `LatestOnly` drops a block only when every claim in it has a newer
//! revision of the same id in some other block.

use crate::block::SealedBlock;
use crate::catalog::CompactionPolicy;
use crate::claim::Claim;
use crate::ids::{NodeId, RevisionId};

use std::collections::BTreeMap;

pub struct Rewritten {
    pub blocks: Vec<SealedBlock>,
    pub dropped: Vec<crate::block::BlockId>,
}

/// Rewrite `blocks` into fresh block ids starting at `next_local`.
pub fn rewrite(
    blocks: &[SealedBlock],
    policy: CompactionPolicy,
    shard: u16,
    next_local: &mut u64,
) -> Rewritten {
    if blocks.is_empty() {
        return Rewritten {
            blocks: Vec::new(),
            dropped: Vec::new(),
        };
    }
    let kept: Vec<&SealedBlock> = match policy {
        CompactionPolicy::KeepAll => blocks.iter().collect(),
        CompactionPolicy::LatestOnly => {
            let newest = newest_revision(blocks);
            blocks
                .iter()
                .filter(|block| !entirely_superseded(block, &newest))
                .collect()
        }
    };
    let dropped = blocks.iter().map(|block| block.id).collect();
    let mut claims = Vec::new();
    for block in &kept {
        claims.extend(block.claims.iter().cloned());
    }
    let local = *next_local;
    *next_local = next_local.saturating_add(1);
    let sealed = if claims.is_empty() {
        Vec::new()
    } else {
        vec![SealedBlock::seal(shard, local, claims)]
    };
    Rewritten {
        blocks: sealed,
        dropped,
    }
}

fn newest_revision(blocks: &[SealedBlock]) -> BTreeMap<NodeId, RevisionId> {
    let mut newest = BTreeMap::new();
    for block in blocks {
        for claim in block.claims.iter() {
            newest
                .entry(claim.id())
                .and_modify(|current: &mut RevisionId| {
                    if claim.revision() > *current {
                        *current = claim.revision();
                    }
                })
                .or_insert(claim.revision());
        }
    }
    newest
}

fn entirely_superseded(block: &SealedBlock, newest: &BTreeMap<NodeId, RevisionId>) -> bool {
    block.claims.iter().all(|claim| {
        newest
            .get(&claim.id())
            .is_some_and(|max| claim.revision() < *max)
    })
}

/// Claims in `before` are still present, byte for byte, after a `KeepAll` rewrite.
pub fn same_claims(before: &[Claim], after: &[SealedBlock]) -> bool {
    let mut left = before.to_vec();
    left.sort_by_key(|claim| claim.residence_key());
    let mut right = Vec::new();
    for block in after {
        right.extend(block.claims.iter().cloned());
    }
    right.sort_by_key(|claim| claim.residence_key());
    left == right
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::SpaceId;
    use crate::kind::Kind;

    fn claim(id: u128, seq: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("member"),
        )
        .with_payload(vec![seq as u8])
    }

    #[test]
    fn keep_all_rewrites_without_dropping_a_revision() {
        let older = SealedBlock::seal(0, 1, vec![claim(1, 1)]);
        let newer = SealedBlock::seal(0, 2, vec![claim(1, 2), claim(2, 1)]);
        let original: Vec<_> = older
            .claims
            .iter()
            .chain(newer.claims.iter())
            .cloned()
            .collect();
        let mut next = 3;
        let rewritten = rewrite(&[older, newer], CompactionPolicy::KeepAll, 0, &mut next);
        assert!(same_claims(&original, &rewritten.blocks));
        assert_eq!(rewritten.dropped.len(), 2);
    }

    #[test]
    fn latest_only_drops_a_block_whose_every_claim_is_superseded() {
        let older = SealedBlock::seal(0, 1, vec![claim(1, 1)]);
        let newer = SealedBlock::seal(0, 2, vec![claim(1, 2)]);
        let mut next = 3;
        let rewritten = rewrite(&[older, newer], CompactionPolicy::LatestOnly, 0, &mut next);
        assert_eq!(rewritten.blocks[0].claims.len(), 1);
        assert_eq!(
            rewritten.blocks[0].claims[0].revision(),
            RevisionId::legacy(2)
        );
        assert_eq!(rewritten.dropped.len(), 2);
    }

    #[test]
    fn latest_only_keeps_a_block_that_still_holds_a_live_revision() {
        let mixed = SealedBlock::seal(0, 1, vec![claim(1, 1), claim(2, 1)]);
        let newer = SealedBlock::seal(0, 2, vec![claim(1, 2)]);
        let mut next = 3;
        let rewritten = rewrite(&[mixed, newer], CompactionPolicy::LatestOnly, 0, &mut next);
        let ids: Vec<_> = rewritten
            .blocks
            .iter()
            .flat_map(|block| block.claims.iter().map(Claim::residence_key))
            .collect();
        assert!(ids.contains(&(NodeId::from_raw(2), RevisionId::legacy(1))));
        assert!(ids.contains(&(NodeId::from_raw(1), RevisionId::legacy(1))));
    }
}
