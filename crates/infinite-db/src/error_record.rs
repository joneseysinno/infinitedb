//! Operation-level error records.
//!
//! Transplanted from 0.4.1 `error_record.rs`. The Hilbert storage point is gone:
//! a record is a claim of kind `error` in the companion error scope, and the
//! bytes of that claim are [`crate::error_record_codec`].

use crate::ids::{RevisionId, SpaceId};

/// Claims of kind `error` live here, not in the scope that failed.
pub const ERROR_SCOPE: SpaceId = SpaceId(u64::MAX);

/// Inclusive revision span of one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationRevisionRange {
    pub first: RevisionId,
    pub last: RevisionId,
}

impl OperationRevisionRange {
    pub fn empty() -> Self {
        Self {
            first: RevisionId::ZERO,
            last: RevisionId::ZERO,
        }
    }

    pub fn single(rev: RevisionId) -> Self {
        Self {
            first: rev,
            last: rev,
        }
    }

    pub fn new(first: RevisionId, last: RevisionId) -> Self {
        Self { first, last }
    }

    pub fn contains(&self, rev: RevisionId) -> bool {
        rev >= self.first && rev <= self.last
    }
}

/// Closed sum of operation failure kinds. There is no nexus-transfer kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ErrorKind {
    ImportValidation,
    ImportBudgetExceeded,
    MergeUnresolved,
    InterruptedSessionIntent,
    CheckpointCollision,
    Custom(u32),
}

/// One entry inside an operation error record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorRecordEntry {
    pub index: usize,
    pub item_id: u64,
    pub class: ErrorKind,
    pub message: String,
}

/// Failure persisted as a claim in [`ERROR_SCOPE`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationErrorRecord {
    pub kind: ErrorKind,
    pub revision_range: OperationRevisionRange,
    pub source_space: SpaceId,
    pub entries: Vec<ErrorRecordEntry>,
}
