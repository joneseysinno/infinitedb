//! Frame query request. Boxes are vector-key boxes, not coordinate boxes.

use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::ids::{RevisionId, SpaceId};
use crate::provenance::FrameId;

/// Per-session revision pin. When set, it overrides a scalar `as_of`.
/// A cut's version vector. Folded sessions are admitted in full (D-050-45).
pub type FrameVersionPin = crate::session::VersionVector;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FrameQueryOptions {
    /// Attach a staleness diagnosis to each resolved claim.
    pub include_diagnosis: bool,
    /// Return suppressed claims with `suppressed: true`.
    pub include_suppressed: bool,
}

/// A frame-scoped read. `region` keeps claims whose vector key meets the box.
/// Claims with no key are outside every region.
#[derive(Debug, Clone)]
pub struct FrameQuery {
    pub frame_id: FrameId,
    pub testimony_space: SpaceId,
    pub region: Option<BoxQuery>,
    pub cell: Option<VectorKey>,
    pub as_of: Option<RevisionId>,
    pub version_vector: Option<FrameVersionPin>,
    pub options: FrameQueryOptions,
}
