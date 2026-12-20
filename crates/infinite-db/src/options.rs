//! How a database is opened.
//!
//! [`OpenOptions`] is the recovery and layout knob from the write path.
//! [`crate::InfiniteDb`] is the call surface over sessions, claims, frames, and
//! the feed. The two stay separate: opening a directory is not a query.

pub use crate::open::OpenOptions;

use std::collections::BTreeSet;

/// Which claim kinds get reverse-indexed rows: node → the claims that name
/// it, read by `incident` (D-050-46).
///
/// A claim already lists its own endpoints, so walking an edge forward
/// from the claim needs no index. The reverse index only answers "who names
/// x?". Kinds nobody walks backwards, such as the geometry of a building
/// model, can skip it and save most of the derivation cost of a write.
///
/// The index is derived and rebuilt at open, so the policy is not stored:
/// opening with another policy rebuilds the index under it. `incident`
/// with `None` for the kind leaves out claims of kinds that are not
/// indexed; `InfiniteDb::incident` with such a kind fails with
/// `EngineError::KindNotIndexed`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ReverseIndex {
    /// Every kind. The default.
    #[default]
    All,
    /// Only these kinds.
    Only(BTreeSet<String>),
    /// Every kind except these.
    Except(BTreeSet<String>),
}

impl ReverseIndex {
    pub fn only<I, S>(kinds: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        ReverseIndex::Only(kinds.into_iter().map(Into::into).collect())
    }

    pub fn except<I, S>(kinds: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        ReverseIndex::Except(kinds.into_iter().map(Into::into).collect())
    }

    /// Whether claims of `kind` get reverse rows.
    pub fn indexes(&self, kind: &str) -> bool {
        match self {
            ReverseIndex::All => true,
            ReverseIndex::Only(kinds) => kinds.contains(kind),
            ReverseIndex::Except(kinds) => !kinds.contains(kind),
        }
    }
}
