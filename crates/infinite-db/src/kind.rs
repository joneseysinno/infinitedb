//! Open kind and role labels, plus the hyperedge polarity matrix inputs.
//!
//! `directionality` is a claim field (D-050-16) because the validation matrix
//! distinguishes "declared undirected, but a tail was attached" from a directed
//! edge. It is not a reader tag: it changes which shapes storage accepts.

use std::cell::RefCell;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

/// A label, one word wide. Claims repeat few labels very often, and each used
/// to hold its own copy of the text, so a thread hands out the one it already
/// has for the labels it saw lately (D-050-83).
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Label(Arc<Box<str>>);

/// Labels a thread remembers. A database with more kinds than this shares
/// fewer of them, and is otherwise the same.
const REMEMBERED: usize = 1024;

thread_local! {
    static LABELS: RefCell<HashSet<Label>> = RefCell::new(HashSet::new());
}

impl std::borrow::Borrow<str> for Label {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl Label {
    fn new(text: &str) -> Self {
        let fresh = || Self(Arc::new(text.into()));
        LABELS
            .try_with(|labels| {
                let mut labels = labels.borrow_mut();
                if let Some(known) = labels.get(text) {
                    return known.clone();
                }
                if labels.len() >= REMEMBERED {
                    labels.clear();
                }
                let label = fresh();
                labels.insert(label.clone());
                label
            })
            // The thread is ending and its labels are gone.
            .unwrap_or_else(|_| fresh())
    }
}

impl fmt::Debug for Label {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Open relationship or record kind. Storage interprets only the reserved ones.
///
/// Shared: every claim, index row, and snapshot that names a kind holds a
/// reference, so a clone is a refcount bump and not a string copy.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Kind(Label);

impl Kind {
    pub fn new(value: impl AsRef<str>) -> Self {
        Self(Label::new(value.as_ref()))
    }

    pub fn as_str(&self) -> &str {
        &self.0.0
    }
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Open endpoint role. A reader may treat it as a port name. Shared like
/// [`Kind`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Role(Label);

impl Role {
    pub fn new(value: impl AsRef<str>) -> Self {
        Self(Label::new(value.as_ref()))
    }

    pub fn as_str(&self) -> &str {
        &self.0.0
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

/// Prefix reserved for kinds storage interprets (CF5). A user kind may not
/// start with it; an unknown `idb:` kind is refused.
pub const SYSTEM_KIND_PREFIX: &str = "idb:";

/// A kind storage interprets. Each has a bare legacy name (`place`) and a
/// prefixed name (`idb:place`); which spellings a database treats as
/// system kinds is its [`SystemKindNames`] (D-050-61).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SystemKind {
    Chart,
    Place,
    Judgment,
    Error,
    Frame,
    IndexRecipe,
    /// A claim describing a kind: its payload encoding, roles and owner
    /// (CF9). Prefixed only: it has no bare name.
    KindDefinition,
    /// Who made a commit and why (D-050-68). Prefixed only.
    CommitNote,
}

impl SystemKind {
    pub const ALL: [SystemKind; 8] = [
        SystemKind::Chart,
        SystemKind::Place,
        SystemKind::Judgment,
        SystemKind::Error,
        SystemKind::Frame,
        SystemKind::IndexRecipe,
        SystemKind::KindDefinition,
        SystemKind::CommitNote,
    ];

    /// The legacy bare name, for the kinds that had one before the prefix.
    pub const fn bare(self) -> Option<&'static str> {
        match self {
            SystemKind::Chart => Some(KIND_CHART),
            SystemKind::Place => Some(KIND_PLACE),
            SystemKind::Judgment => Some(KIND_JUDGMENT),
            SystemKind::Error => Some(KIND_ERROR),
            SystemKind::Frame => Some(crate::frame::KIND_FRAME),
            SystemKind::IndexRecipe => Some(crate::index_recipe::KIND_INDEX_RECIPE),
            SystemKind::KindDefinition | SystemKind::CommitNote => None,
        }
    }

    /// The prefixed name. Every database reads it as this system kind.
    pub const fn prefixed(self) -> &'static str {
        match self {
            SystemKind::Chart => "idb:chart",
            SystemKind::Place => "idb:place",
            SystemKind::Judgment => "idb:judgment",
            SystemKind::Error => "idb:error",
            SystemKind::Frame => "idb:frame",
            SystemKind::IndexRecipe => "idb:index_recipe",
            SystemKind::KindDefinition => "idb:kind_definition",
            SystemKind::CommitNote => "idb:commit_note",
        }
    }

    /// The prefixed name as a [`Kind`]. Builders write this spelling, so
    /// what they write means the same in every database.
    pub fn kind(self) -> Kind {
        Kind::new(self.prefixed())
    }

    fn from_prefixed(kind: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|which| which.prefixed() == kind)
    }

    fn from_bare(kind: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|which| which.bare() == Some(kind))
    }
}

/// Which spellings a database reads as system kinds (CF5, D-050-61). Fixed
/// when the database is created and recorded in `meta/system_kinds.bin`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum SystemKindNames {
    /// `place` and `idb:place` are both the system kind (the default, and
    /// every database made before D-050-61).
    #[default]
    BareAndPrefixed,
    /// Only `idb:place` is; `place`, `chart` and the other bare names are
    /// ordinary user kinds with no storage rules.
    PrefixedOnly,
}

impl SystemKindNames {
    /// The system kind `kind` names in this database, if any.
    pub fn of(self, kind: &str) -> Option<SystemKind> {
        if let Some(found) = SystemKind::from_prefixed(kind) {
            return Some(found);
        }
        match self {
            SystemKindNames::BareAndPrefixed => SystemKind::from_bare(kind),
            SystemKindNames::PrefixedOnly => None,
        }
    }

    /// The spelling a builder writes for `which` in this database: the bare
    /// name where it has one and bare names are system kinds, so an
    /// existing database keeps writing what it always wrote; the prefixed
    /// name otherwise.
    pub fn kind_for(self, which: SystemKind) -> Kind {
        match (self, which.bare()) {
            (SystemKindNames::BareAndPrefixed, Some(bare)) => Kind::new(bare),
            _ => which.kind(),
        }
    }

    /// Whether `kind` is `which` in this database.
    pub fn is(self, kind: &str, which: SystemKind) -> bool {
        self.of(kind) == Some(which)
    }

    /// Byte form for `meta/system_kinds.bin`.
    pub fn to_byte(self) -> u8 {
        match self {
            SystemKindNames::BareAndPrefixed => 0,
            SystemKindNames::PrefixedOnly => 1,
        }
    }

    pub fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(SystemKindNames::BareAndPrefixed),
            1 => Some(SystemKindNames::PrefixedOnly),
            _ => None,
        }
    }
}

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

#[cfg(test)]
mod system_kind_tests {
    use super::*;

    #[test]
    fn both_spellings_are_system_kinds_by_default() {
        let names = SystemKindNames::default();
        for which in SystemKind::ALL {
            assert_eq!(names.of(which.prefixed()), Some(which));
            if let Some(bare) = which.bare() {
                assert_eq!(names.of(bare), Some(which));
            }
        }
        assert_eq!(names.of("member"), None);
        assert_eq!(names.of("kind_definition"), None, "no bare name");
    }

    #[test]
    fn prefixed_only_frees_the_bare_names() {
        let names = SystemKindNames::PrefixedOnly;
        assert_eq!(names.of("place"), None);
        assert_eq!(names.of("chart"), None);
        assert_eq!(names.of("idb:place"), Some(SystemKind::Place));
    }
}
