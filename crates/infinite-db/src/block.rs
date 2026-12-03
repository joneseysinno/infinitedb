//! One sealed block. Claims are laid out in chart-key order, then `(id, revision)`.
//!
//! A block of ordinary claims stays in id order, because those claims have no
//! chart key. Place claims in the same block are ordered by their key bytes.
//! The id filter is the sorted set of ids in the block (D-ID2). It is exact:
//! point-lookup numbers from the 0.4.1 baseline were not recorded, and a hash
//! filter would be allowed to answer maybe.

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::claim::Claim;
use crate::ids::NodeId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockId {
    pub shard: u16,
    pub local: u64,
}

#[derive(Debug, Clone)]
pub struct SealedBlock {
    pub id: BlockId,
    pub claims: Arc<[Claim]>,
    pub ids: Arc<[NodeId]>,
}

impl SealedBlock {
    pub fn seal(shard: u16, local: u64, mut claims: Vec<Claim>) -> Self {
        claims.sort_by(|left, right| {
            chart_key(left)
                .cmp(chart_key(right))
                .then_with(|| left.id().cmp(&right.id()))
                .then_with(|| left.revision().cmp(&right.revision()))
        });
        let ids: BTreeSet<NodeId> = claims.iter().map(Claim::id).collect();
        Self {
            id: BlockId { shard, local },
            claims: Arc::from(claims),
            ids: Arc::from(ids.into_iter().collect::<Vec<_>>()),
        }
    }

    pub fn contains_id(&self, id: NodeId) -> bool {
        self.ids.binary_search(&id).is_ok()
    }
}

/// Place claims sort by their key bytes. Every other claim has an empty key,
/// so a block with no places stays in `(id, revision)` order.
fn chart_key(claim: &Claim) -> &[u8] {
    if claim.kind().as_str() == crate::kind::KIND_PLACE {
        claim.payload()
    } else {
        b""
    }
}
