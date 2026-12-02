//! Computation provenance. Inputs are `(NodeId, revision)` pins.
//!
//! Existence of an input is not checked here. A missing node is a legal dangling
//! reference. An empty input list is a local shape error.

use crate::ids::{NodeId, RevisionId};

/// One lineage input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InputPin {
    pub node: NodeId,
    pub revision: RevisionId,
}

/// Structured input pins for a derived claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputationProvenance {
    pub inputs: Vec<InputPin>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ComputationValidationError {
    EmptyInputs,
}

impl std::fmt::Display for ComputationValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ComputationValidationError::EmptyInputs => {
                f.write_str("computation inputs cannot be empty")
            }
        }
    }
}

impl std::error::Error for ComputationValidationError {}

impl ComputationProvenance {
    /// Local shape check. Does not look up inputs.
    pub fn validate_local(&self) -> Result<(), ComputationValidationError> {
        if self.inputs.is_empty() {
            Err(ComputationValidationError::EmptyInputs)
        } else {
            Ok(())
        }
    }
}
