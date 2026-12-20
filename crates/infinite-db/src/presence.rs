//! Presence: how the ledger answers "is there a claim for this id?" at a
//! sealed cut. Absence is typed (D-050-38):
//!
//! - **Silent**: no claim about the id exists at the cut. Silence is
//!   open-world: it means nobody has spoken, never that the answer is false.
//! - **Buried**: the latest revision is a tombstone. The history stays.
//! - **Empty**: the latest revision declares the id and kind; its value is
//!   pending (D-050-41).
//! - **Denied**: the latest revision asserts that the subject has none
//!   (D-050-42).
//! - **Present**: the latest revision is a live claim with a value, which
//!   may be blank on purpose.
//!
//! "Void" is reserved for space: bounded, allotted capacity that holds
//! nothing and is ready for use. It is not a ledger state.
//!
//! Presence is not monotone. Callers pass a [`crate::sealed_cut::SealedCut`].

use crate::claim::Claim;
use crate::ids::RevisionId;

/// What the ledger holds for one id at a sealed cut.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Presence {
    /// No claim about this id at the cut.
    Silent,
    /// The latest revision is a tombstone; `last` is its revision.
    Buried { last: RevisionId },
    /// The latest revision is a live claim with a value (possibly blank).
    Present(Box<Claim>),
    /// The latest revision is declared with its value pending.
    Empty(Box<Claim>),
    /// The latest revision denies: its subject has none.
    Denied(Box<Claim>),
}

impl Presence {
    pub fn is_silent(&self) -> bool {
        matches!(self, Presence::Silent)
    }

    pub fn is_buried(&self) -> bool {
        matches!(self, Presence::Buried { .. })
    }

    pub fn is_present(&self) -> bool {
        matches!(self, Presence::Present(_))
    }

    pub fn is_empty(&self) -> bool {
        matches!(self, Presence::Empty(_))
    }

    pub fn is_denied(&self) -> bool {
        matches!(self, Presence::Denied(_))
    }

    /// The live claim, when there is one: present, empty or denied.
    pub fn claim(&self) -> Option<&Claim> {
        match self {
            Presence::Present(claim) | Presence::Empty(claim) | Presence::Denied(claim) => {
                Some(claim)
            }
            _ => None,
        }
    }
}

/// [`Presence`] without the claim: which state an id is in, and at which
/// revision. Indexes answer with this so they never merge buried and silent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Standing {
    Silent,
    /// Buried at `last`.
    Buried {
        last: RevisionId,
    },
    /// Live (present, empty or denied) at `revision`.
    Live {
        revision: RevisionId,
    },
}

impl Standing {
    /// From the newest admitted `(revision, tombstone)`, if any.
    pub fn of(latest: Option<(RevisionId, bool)>) -> Self {
        match latest {
            None => Standing::Silent,
            Some((last, true)) => Standing::Buried { last },
            Some((revision, false)) => Standing::Live { revision },
        }
    }

    /// The live revision, when the id is live.
    pub fn live(self) -> Option<RevisionId> {
        match self {
            Standing::Live { revision } => Some(revision),
            _ => None,
        }
    }
}

impl Presence {
    /// The same state without the claim.
    pub fn standing(&self) -> Standing {
        match self {
            Presence::Silent => Standing::Silent,
            Presence::Buried { last } => Standing::Buried { last: *last },
            Presence::Present(claim) | Presence::Empty(claim) | Presence::Denied(claim) => {
                Standing::Live {
                    revision: claim.revision(),
                }
            }
        }
    }
}

/// A computed value, or silence because an input was silent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SilentOr<T> {
    Silent,
    Known(T),
}

/// The 0.5 name of [`SilentOr`].
#[deprecated(note = "renamed to SilentOr (D-050-38)")]
pub type VoidOr<T> = SilentOr<T>;

impl<T> SilentOr<T> {
    pub fn map<U, F: FnOnce(T) -> U>(self, f: F) -> SilentOr<U> {
        match self {
            SilentOr::Silent => SilentOr::Silent,
            SilentOr::Known(value) => SilentOr::Known(f(value)),
        }
    }

    pub fn zip_with<U, V, F: FnOnce(T, U) -> V>(self, other: SilentOr<U>, f: F) -> SilentOr<V> {
        match (self, other) {
            (SilentOr::Known(left), SilentOr::Known(right)) => SilentOr::Known(f(left, right)),
            _ => SilentOr::Silent,
        }
    }

    pub fn is_silent(&self) -> bool {
        matches!(self, SilentOr::Silent)
    }

    pub fn known(self) -> Option<T> {
        match self {
            SilentOr::Known(value) => Some(value),
            SilentOr::Silent => None,
        }
    }
}

/// Kleene logic: an answer that does not depend on the silent input is
/// still known (D-050-43). `false AND silent` is false; `true OR silent`
/// is true.
impl SilentOr<bool> {
    pub fn and(self, other: SilentOr<bool>) -> SilentOr<bool> {
        match (self, other) {
            (SilentOr::Known(false), _) | (_, SilentOr::Known(false)) => SilentOr::Known(false),
            (SilentOr::Known(true), SilentOr::Known(true)) => SilentOr::Known(true),
            _ => SilentOr::Silent,
        }
    }

    pub fn or(self, other: SilentOr<bool>) -> SilentOr<bool> {
        match (self, other) {
            (SilentOr::Known(true), _) | (_, SilentOr::Known(true)) => SilentOr::Known(true),
            (SilentOr::Known(false), SilentOr::Known(false)) => SilentOr::Known(false),
            _ => SilentOr::Silent,
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn not(self) -> SilentOr<bool> {
        self.map(|value| !value)
    }
}

/// How an aggregate treats silent inputs (D-050-43). There is no default:
/// each aggregate names its policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SilencePolicy {
    /// Any silent input makes the result silent.
    Strict,
    /// Silent inputs are left out. With no known input the result is silent.
    SkipSilent,
}

/// Fold `items` with `step`, under `policy`.
pub fn aggregate<T, A>(
    items: impl IntoIterator<Item = SilentOr<T>>,
    policy: SilencePolicy,
    init: A,
    mut step: impl FnMut(A, T) -> A,
) -> SilentOr<A> {
    let mut acc = init;
    let mut known = 0usize;
    for item in items {
        match item {
            SilentOr::Known(value) => {
                acc = step(acc, value);
                known += 1;
            }
            SilentOr::Silent => {
                if policy == SilencePolicy::Strict {
                    return SilentOr::Silent;
                }
            }
        }
    }
    if known == 0 {
        SilentOr::Silent
    } else {
        SilentOr::Known(acc)
    }
}

pub trait SilentState {
    /// True when the container has never held a claim. A buried history is not silent.
    fn is_silent(&self) -> bool;
}

#[derive(Debug, Clone, Copy)]
pub struct HistoryView<'a> {
    pub history: &'a [Claim],
}

impl SilentState for HistoryView<'_> {
    fn is_silent(&self) -> bool {
        self.history.is_empty()
    }
}

/// `history` is one subject's revisions, already limited to the sealed cut.
pub fn classify_presence(history: &[Claim]) -> Presence {
    latest_presence(history.iter().max_by_key(|claim| claim.revision()).cloned())
}

/// Presence from the newest admitted claim, tombstone included.
pub fn latest_presence(latest: Option<Claim>) -> Presence {
    match latest {
        None => Presence::Silent,
        Some(claim) if claim.tombstone() => Presence::Buried {
            last: claim.revision(),
        },
        Some(claim) if claim.denied() => Presence::Denied(Box::new(claim)),
        Some(claim) if claim.is_pending() => Presence::Empty(Box::new(claim)),
        Some(claim) => Presence::Present(Box::new(claim)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{NodeId, SpaceId};
    use crate::kind::Kind;

    fn claim(rev: u64, tombstone: bool) -> Claim {
        Claim::new(
            NodeId::from_raw(1),
            RevisionId::legacy(rev),
            SpaceId(1),
            Kind::new("place"),
        )
        .with_tombstone(tombstone)
    }

    #[test]
    fn zip_with_propagates_silence() {
        assert!(
            SilentOr::Known(1)
                .zip_with(SilentOr::<i32>::Silent, |a, b| a + b)
                .is_silent()
        );
        assert_eq!(
            SilentOr::Known(1).zip_with(SilentOr::Known(2), |a, b| a + b),
            SilentOr::Known(3)
        );
    }

    #[test]
    fn map_preserves_silence() {
        assert!(SilentOr::<i32>::Silent.map(|x| x + 1).is_silent());
        assert_eq!(SilentOr::Known(2).map(|x| x + 1), SilentOr::Known(3));
    }

    #[test]
    fn three_presence_states() {
        assert!(matches!(classify_presence(&[]), Presence::Silent));
        assert!(matches!(
            classify_presence(&[claim(1, false)]),
            Presence::Present(_)
        ));
        assert!(matches!(
            classify_presence(&[claim(1, false), claim(2, true)]),
            Presence::Buried { .. }
        ));
    }

    #[test]
    fn buried_history_is_not_silent() {
        assert!(HistoryView { history: &[] }.is_silent());
        assert!(
            !HistoryView {
                history: &[claim(1, true)]
            }
            .is_silent()
        );
    }

    #[test]
    fn kleene_logic_keeps_answers_that_do_not_depend_on_silence() {
        let t = SilentOr::Known(true);
        let f = SilentOr::Known(false);
        let s = SilentOr::<bool>::Silent;
        assert_eq!(f.and(s), f);
        assert_eq!(s.and(f), f);
        assert!(t.and(s).is_silent());
        assert_eq!(t.or(s), t);
        assert!(f.or(s).is_silent());
        assert!(s.not().is_silent());
        assert_eq!(t.and(t), t);
    }

    #[test]
    fn aggregates_name_their_silence_policy() {
        let items = || vec![SilentOr::Known(2u64), SilentOr::Silent, SilentOr::Known(3)];
        assert!(aggregate(items(), SilencePolicy::Strict, 0, |a, b| a + b).is_silent());
        assert_eq!(
            aggregate(items(), SilencePolicy::SkipSilent, 0, |a, b| a + b),
            SilentOr::Known(5)
        );
        let none: Vec<SilentOr<u64>> = vec![SilentOr::Silent];
        assert!(aggregate(none, SilencePolicy::SkipSilent, 0, |a, b| a + b).is_silent());
    }
}
