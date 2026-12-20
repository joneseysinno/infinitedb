//! Open kind and role labels, plus the hyperedge polarity matrix inputs.
//!
//! `directionality` is a claim field (D-050-16) because the validation matrix
//! distinguishes "declared undirected, but a tail was attached" from a directed
//! edge. It is not a reader tag: it changes which shapes storage accepts.

use std::fmt;
use std::sync::Arc;

/// Open relationship or record kind. Storage interprets only the reserved ones.
///
/// Shared: every claim, index row, and snapshot that names a kind holds a
/// reference, so a clone is a refcount bump and not a string copy.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Kind(Arc<str>);

impl Kind {
    pub fn new(value: impl Into<String>) -> Self {
        Self(Arc::from(value.into()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Open endpoint role. A reader may treat it as a port name. Shared like
/// [`Kind`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Role(Arc<str>);

impl Role {
    pub fn new(value: impl Into<String>) -> Self {
        Self(Arc::from(value.into()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Reserved kind: chart spec for one container.
pub const KIND_CHART: &str = "chart";
/// Reserved kind: a place claim. Only the position part has a storage shape.
pub const KIND_PLACE: &str = "place";
/// Reserved kind: a judgment. Subject pin is `(NodeId, revision)`.
pub const KIND_JUDGMENT: &str = "judgment";
/// Operation error record, stored in the companion error scope.
pub const KIND_ERROR: &str = "error";

/// Structural endpoint polarity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Polarity {
    Tail,
    Head,
    #[default]
    Neutral,
}

/// Edge-level directionality.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Directionality {
    #[default]
    Undirected,
    Directed,
}
