//! Block-granular compaction (D-ID7).
//!
//! Compaction rewrites every claim into new blocks and drops none (D-050-36).
//! A tombstone buries a claim; it never erases one, and neither does compaction.

use crate::block::SealedBlock;
use crate::catalog::CompactionPolicy;
use crate::claim::Claim;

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
    use crate::ids::{NodeId, RevisionId, SpaceId};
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
    fn a_superseded_block_is_kept() {
        let older = SealedBlock::seal(0, 1, vec![claim(1, 1)]);
        let newer = SealedBlock::seal(0, 2, vec![claim(1, 2)]);
        let mut next = 3;
        let rewritten = rewrite(&[older, newer], CompactionPolicy::KeepAll, 0, &mut next);
        let revisions: Vec<_> = rewritten
            .blocks
            .iter()
            .flat_map(|block| block.claims.iter().map(Claim::revision))
            .collect();
        assert!(revisions.contains(&RevisionId::legacy(1)));
        assert!(revisions.contains(&RevisionId::legacy(2)));
    }
}
