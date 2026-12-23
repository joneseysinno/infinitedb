//! Typed failures of the write path.
//!
//! The 0.4.1 `EngineError` also carried reader, registry, and sync failures.
//! Those stay out of this core (D-050-6, D-050-7, D-050-3). What remains is the
//! `try_*` surface a session write can actually return.

use std::io;

use crate::hlc::SessionId;
use crate::hlc_clock::ClockSkewError;
use crate::ids::NodeId;
use crate::session::VersionVector;
use crate::storage_error::StorageError;
use crate::validate::ValidateError;

#[derive(Debug)]
#[non_exhaustive]
pub enum EngineError {
    Validation(ValidateError),
    Clock(ClockSkewError),
    Io(std::io::Error),
    Intent(String),
    Storage(StorageError),
    /// A sealed cut was asked for before every pinned session had committed.
    CutNotSealed {
        lagging: Vec<SessionId>,
    },
    /// Derived indexes did not apply the submitted batches before the deadline.
    IndexLag,
    /// A sealed chart read needs a revision the feed floor already dropped.
    BehindRetention {
        oldest_available: VersionVector,
    },
    /// The commit's WAL fsync landed, so the intent is committed and reopen
    /// admits it, but a later step failed (D-050-31). This process may show
    /// none, some, or all of it until reopen. Do not retry the commit: a
    /// retry writes the claims again under new revisions.
    CommittedWithError(Box<EngineError>),
    /// The database has used its allotted capacity: no void is left
    /// (D-050-44). Nothing was written.
    CapacityFull {
        allotted: u64,
        used: u64,
    },
    /// An exclusive scope's slot is held live by another session
    /// (D-050-44). Nothing was written.
    SlotOccupied {
        id: NodeId,
        holder: SessionId,
    },
    /// `incident` was asked for a kind the reverse-index policy leaves out
    /// (D-050-46). Walk such claims forward from their endpoints instead.
    KindNotIndexed {
        kind: String,
    },
    /// A different claim is already stored, or in the same batch, under this
    /// `(id, revision)`. A key names one claim forever (CF1). Nothing was
    /// written.
    TwinRevision {
        id: NodeId,
        revision: crate::ids::RevisionId,
    },
    /// An import batch mentions a session its writer table does not name
    /// (CF2). Nothing was written.
    UnknownWriter {
        session: crate::hlc::SessionId,
    },
    /// No commit record covers this revision: it was never committed, or it
    /// was written before `commits.bin` existed (0.5.0). See
    /// `Database::record_past_commits` (D-050-67).
    CommitNotRecorded {
        session: SessionId,
        revision: crate::ids::RevisionId,
    },
    /// No such branch, or it is main, which is not a fork of anything.
    BranchNotFound(crate::branch::BranchId),
    /// A counter that names writers or revisions reached the end of its
    /// space and would have wrapped onto a value already used (CF2).
    /// Nothing was written.
    IdSpaceExhausted {
        what: &'static str,
    },
}

impl EngineError {
    /// Whether the intent this error came from is durable and will be
    /// admitted on reopen. Every other `commit` error means not admitted.
    pub fn is_committed(&self) -> bool {
        matches!(self, EngineError::CommittedWithError(_))
    }
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineError::Validation(err) => write!(f, "claim rejected: {err}"),
            EngineError::Clock(err) => write!(f, "{err}"),
            EngineError::Io(err) => write!(f, "{err}"),
            EngineError::Intent(message) => f.write_str(message),
            EngineError::Storage(err) => write!(f, "{err}"),
            EngineError::CutNotSealed { lagging } => {
                write!(f, "cut not sealed; lagging sessions: ")?;
                for (index, session) in lagging.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{}", session.0)?;
                }
                Ok(())
            }
            EngineError::IndexLag => {
                f.write_str("derived indexes did not catch up before the deadline")
            }
            EngineError::BehindRetention { .. } => {
                f.write_str("sealed chart cut is behind retention")
            }
            EngineError::CommittedWithError(err) => write!(
                f,
                "intent is durable and reopen admits it, but publishing it failed: {err}"
            ),
            EngineError::CapacityFull { allotted, used } => write!(
                f,
                "no void left: {used} of {allotted} allotted bytes are used"
            ),
            EngineError::SlotOccupied { id, holder } => write!(
                f,
                "slot {id:?} is held by session {} in an exclusive scope",
                holder.0
            ),
            EngineError::KindNotIndexed { kind } => {
                write!(f, "kind {kind:?} is not reverse-indexed")
            }
            EngineError::TwinRevision { id, revision } => write!(
                f,
                "a different claim is already stored as {id:?} at revision {revision}"
            ),
            EngineError::UnknownWriter { session } => write!(
                f,
                "the import batch names no writer for its session {}",
                session.0
            ),
            EngineError::CommitNotRecorded { session, revision } => write!(
                f,
                "no commit published session {} revision {revision}",
                session.0
            ),
            EngineError::BranchNotFound(id) => write!(f, "branch {} not found", id.0),
            EngineError::IdSpaceExhausted { what } => {
                write!(f, "{what} space is exhausted; refusing to reuse a value")
            }
        }
    }
}

impl std::error::Error for EngineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            EngineError::Validation(err) => Some(err),
            EngineError::Clock(err) => Some(err),
            EngineError::Io(err) => Some(err),
            EngineError::Intent(_)
            | EngineError::CutNotSealed { .. }
            | EngineError::IndexLag
            | EngineError::BehindRetention { .. }
            | EngineError::CapacityFull { .. }
            | EngineError::SlotOccupied { .. }
            | EngineError::KindNotIndexed { .. }
            | EngineError::TwinRevision { .. }
            | EngineError::UnknownWriter { .. }
            | EngineError::CommitNotRecorded { .. }
            | EngineError::BranchNotFound(_)
            | EngineError::IdSpaceExhausted { .. } => None,
            EngineError::Storage(err) => Some(err),
            EngineError::CommittedWithError(err) => Some(err.as_ref()),
        }
    }
}

impl From<ValidateError> for EngineError {
    fn from(err: ValidateError) -> Self {
        Self::Validation(err)
    }
}

impl From<ClockSkewError> for EngineError {
    fn from(err: ClockSkewError) -> Self {
        Self::Clock(err)
    }
}

impl From<io::Error> for EngineError {
    fn from(err: io::Error) -> Self {
        if let Some(exhausted) = err
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<IdSpaceExhausted>())
        {
            return Self::IdSpaceExhausted { what: exhausted.0 };
        }
        Self::Io(err)
    }
}

/// Carried inside an `io::Error` by code that returns `io::Result`, and
/// turned into [`EngineError::IdSpaceExhausted`] at the engine boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdSpaceExhausted(pub &'static str);

impl std::fmt::Display for IdSpaceExhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} space is exhausted; refusing to reuse a value",
            self.0
        )
    }
}

impl std::error::Error for IdSpaceExhausted {}

impl From<StorageError> for EngineError {
    fn from(err: StorageError) -> Self {
        Self::Storage(err)
    }
}
