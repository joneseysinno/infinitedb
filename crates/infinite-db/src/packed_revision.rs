//! A revision with its session, in 24 bytes.
//!
//! Every claim has one of these in several indexes, so what padding costs
//! here is paid per claim. As separate fields the same facts take 32 bytes,
//! 40 with a flag next to them (D-050-83).

use crate::hlc::{HlcStamp, SessionId};
use crate::ids::{NodeId, RevisionId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PackedRevision {
    physical_ms: u64,
    stamp_session: u32,
    sequence: u32,
    /// The claim's session. The same as the stamp's, but for legacy stamps.
    session: u32,
    logical: u16,
    pub(crate) tombstone: bool,
    /// One byte for the owner's use.
    pub(crate) extra: u8,
}

const _: () = assert!(std::mem::size_of::<PackedRevision>() == 24);

impl PackedRevision {
    pub(crate) fn new(revision: RevisionId, session: SessionId, tombstone: bool) -> Self {
        let stamp = revision.stamp();
        Self {
            physical_ms: stamp.physical_ms,
            stamp_session: stamp.session,
            sequence: stamp.sequence,
            session: session.0,
            logical: stamp.logical,
            tombstone,
            extra: 0,
        }
    }

    pub(crate) fn revision(&self) -> RevisionId {
        RevisionId::from_stamp(HlcStamp {
            physical_ms: self.physical_ms,
            logical: self.logical,
            session: self.stamp_session,
            sequence: self.sequence,
        })
    }

    pub(crate) fn session(&self) -> SessionId {
        SessionId(self.session)
    }
}

/// A node id that does not ask for 16-byte alignment, so a row with one can
/// be 40 or 48 bytes and not 64.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PackedId([u64; 2]);

impl From<NodeId> for PackedId {
    fn from(id: NodeId) -> Self {
        Self([(id.raw() >> 64) as u64, id.raw() as u64])
    }
}

impl From<PackedId> for NodeId {
    fn from(id: PackedId) -> Self {
        NodeId::from_raw(u128::from(id.0[0]) << 64 | u128::from(id.0[1]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packing_loses_nothing() {
        let stamp = HlcStamp {
            physical_ms: u64::MAX - 1,
            logical: 0xABCD,
            session: 0xDEAD_BEEF,
            sequence: 0x1234_5678,
        };
        let revision = RevisionId::from_stamp(stamp);
        let packed = PackedRevision::new(revision, SessionId(9), true);
        assert_eq!(packed.revision(), revision);
        assert_eq!((packed.session(), packed.tombstone), (SessionId(9), true));
        for raw in [0, 1, u128::MAX, 7 << 64 | 5] {
            let id = NodeId::from_raw(raw);
            assert_eq!(NodeId::from(PackedId::from(id)), id);
        }
    }
}
