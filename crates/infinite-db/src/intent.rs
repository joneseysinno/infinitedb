//! Intent checkpoint descriptors.
//!
//! Transplanted from 0.4.1 `intent_checkpoint.rs`. `NexusTransfer` is not a
//! variant (D-050-7): reader-side transfer is outside the core.

use crate::error_record::OperationRevisionRange;
use crate::ids::RevisionId;

/// Operation kind carried on an intent checkpoint frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IntentOperationKind {
    General,
    Insert,
    HypergraphWrite,
    Custom(u32),
}

/// All WAL frames since the previous checkpoint are one logical operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IntentCheckpoint {
    pub first_revision: RevisionId,
    pub last_revision: RevisionId,
    pub kind: IntentOperationKind,
    /// Global commit order. Zero on a checkpoint that has not been published.
    pub commit_seq: u64,
}

impl IntentCheckpoint {
    pub fn new(
        first_revision: RevisionId,
        last_revision: RevisionId,
        kind: IntentOperationKind,
    ) -> Self {
        Self {
            first_revision,
            last_revision,
            kind,
            commit_seq: 0,
        }
    }

    pub fn with_commit_seq(mut self, commit_seq: u64) -> Self {
        self.commit_seq = commit_seq;
        self
    }

    pub fn revision_range(&self) -> OperationRevisionRange {
        OperationRevisionRange::new(self.first_revision, self.last_revision)
    }
}
