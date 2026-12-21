//! Authoring-frame provenance. Transplanted from 0.4.1 `provenance.rs`.
//! `RevisionId` replaces the positional address module.

use crate::ids::RevisionId;

/// Opaque frame identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FrameId(pub u64);

/// Frame the author was reading when an assertion was made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthoringFrameProvenance {
    pub frame_id: FrameId,
    pub as_of: RevisionId,
}

/// Validation failures for authoring-frame provenance.
///
/// `AsOfExceedsCommit` needs the session's commit ceiling, which is not part of
/// local claim validation. The session path (W1) is what raises it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProvenanceError {
    AsOfExceedsCommit {
        as_of: RevisionId,
        commit_ceiling: RevisionId,
    },
}

impl std::fmt::Display for ProvenanceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProvenanceError::AsOfExceedsCommit {
                as_of,
                commit_ceiling,
            } => write!(
                f,
                "authoring frame as_of {as_of} exceeds commit ceiling {commit_ceiling}"
            ),
        }
    }
}

impl std::error::Error for ProvenanceError {}

/// Authoring frame plus computation lineage. Both are optional.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Provenance {
    pub authoring: Option<AuthoringFrameProvenance>,
    pub computation: Option<crate::computation::ComputationProvenance>,
}
