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

/// Rewrite `blocks` into fresh block ids starting at `next_local`, at most
/// `max_claims` claims each. The output is cut from one `(id, revision)`
/// order, so each new block covers one id range: a block is the unit the
/// block cache evicts, and one block per shard would make the whole shard
/// one unit (D-050-51).
pub fn rewrite(
    blocks: &[SealedBlock],
    policy: CompactionPolicy,
    shard: u16,
    next_local: &mut u64,
    max_claims: usize,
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
    let dropped = blocks.iter().map(SealedBlock::id).collect();
    let mut claims = Vec::new();
    for block in &kept {
        claims.extend(block.decoded().claims().iter().cloned());
    }
    claims.sort_by_key(Claim::residence_key);
    let mut sealed = Vec::new();
    let mut rest = claims;
    while !rest.is_empty() {
        let tail = rest.split_off(rest.len().min(max_claims.max(1)));
        let local = *next_local;
        *next_local = next_local.saturating_add(1);
        sealed.push(SealedBlock::seal(
            shard,
            local,
            std::mem::replace(&mut rest, tail),
        ));
    }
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
        right.extend(block.decoded().claims().iter().cloned());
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
            .decoded()
            .claims()
            .iter()
            .chain(newer.decoded().claims().iter())
            .cloned()
            .collect();
        let mut next = 3;
        let rewritten = rewrite(&[older, newer], CompactionPolicy::KeepAll, 0, &mut next, 2);
        assert!(same_claims(&original, &rewritten.blocks));
        assert_eq!(rewritten.dropped.len(), 2);
        assert_eq!(rewritten.blocks.len(), 2, "cut at two claims a block");
        assert_eq!(next, 5);
    }

    #[test]
    fn a_superseded_block_is_kept() {
        let older = SealedBlock::seal(0, 1, vec![claim(1, 1)]);
        let newer = SealedBlock::seal(0, 2, vec![claim(1, 2)]);
        let mut next = 3;
        let rewritten = rewrite(
            &[older, newer],
            CompactionPolicy::KeepAll,
            0,
            &mut next,
            usize::MAX,
        );
        let revisions: Vec<_> = rewritten
            .blocks
            .iter()
            .flat_map(|block| {
                block
                    .decoded()
                    .claims()
                    .iter()
                    .map(Claim::revision)
                    .collect::<Vec<_>>()
            })
            .collect();
        assert!(revisions.contains(&RevisionId::legacy(1)));
        assert!(revisions.contains(&RevisionId::legacy(2)));
    }
}
