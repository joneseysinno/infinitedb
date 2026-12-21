//! Judgment records. A subject pin is `(NodeId, revision)`.

use crate::ids::{NodeId, RevisionId};
use crate::provenance::AuthoringFrameProvenance;

/// Arbiter stream identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ArbiterId(pub u64);

/// Lower ids collide with reserved key-layout regions. Production overlays use ids at or above this.
pub const RESERVED_ARBITER_ID_THRESHOLD: u64 = 10;

/// Judgment identity within an arbiter stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JudgmentId(pub u64);

/// The subject a judgment evaluates. Re-placing the node writes a new revision
/// and does not move this pin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubjectPin {
    pub node: NodeId,
    pub revision: RevisionId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JudgmentVerdict {
    Pass,
    Fail,
    Conflict,
    Annotate,
    Custom(String),
}

impl JudgmentVerdict {
    pub fn label(&self) -> &str {
        match self {
            JudgmentVerdict::Pass => "pass",
            JudgmentVerdict::Fail => "fail",
            JudgmentVerdict::Conflict => "conflict",
            JudgmentVerdict::Annotate => "annotate",
            JudgmentVerdict::Custom(text) => text,
        }
    }

    pub fn parse(label: &str) -> Self {
        match label {
            "pass" => Self::Pass,
            "fail" => Self::Fail,
            "conflict" => Self::Conflict,
            "annotate" => Self::Annotate,
            other => Self::Custom(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JudgmentRecord {
    pub id: JudgmentId,
    pub arbiter: ArbiterId,
    pub subject: SubjectPin,
    pub verdict: JudgmentVerdict,
    pub rationale: Option<String>,
    pub authoring_frame: Option<AuthoringFrameProvenance>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArbiterStream {
    pub id: ArbiterId,
    pub assertion_space: crate::ids::SpaceId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum JudgmentValidationError {
    UnknownArbiter(ArbiterId),
    ReservedArbiter(ArbiterId),
    InvalidSubjectPin(String),
    EmptyVerdict,
}

impl std::fmt::Display for JudgmentValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JudgmentValidationError::UnknownArbiter(id) => {
                write!(f, "unknown arbiter stream {}", id.0)
            }
            JudgmentValidationError::ReservedArbiter(id) => {
                write!(f, "arbiter id {} is below the reserved threshold", id.0)
            }
            JudgmentValidationError::InvalidSubjectPin(message) => f.write_str(message),
            JudgmentValidationError::EmptyVerdict => {
                f.write_str("judgment verdict cannot be empty")
            }
        }
    }
}

impl std::error::Error for JudgmentValidationError {}

pub fn validate_arbiter_id(id: ArbiterId) -> Result<(), JudgmentValidationError> {
    if id.0 < RESERVED_ARBITER_ID_THRESHOLD {
        Err(JudgmentValidationError::ReservedArbiter(id))
    } else {
        Ok(())
    }
}
