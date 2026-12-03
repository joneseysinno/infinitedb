//! Void algebra. Absence is typed: never written, tombstoned, or present.
//!
//! Presence is not monotone. Callers pass a [`crate::sealed_cut::SealedCut`].

use crate::claim::Claim;
use crate::ids::RevisionId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Presence {
    Void,
    Tombstoned { last: RevisionId },
    Present(Box<Claim>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VoidOr<T> {
    Void,
    Known(T),
}

impl<T> VoidOr<T> {
    pub fn map<U, F: FnOnce(T) -> U>(self, f: F) -> VoidOr<U> {
        match self {
            VoidOr::Void => VoidOr::Void,
            VoidOr::Known(value) => VoidOr::Known(f(value)),
        }
    }

    pub fn zip_with<U, V, F: FnOnce(T, U) -> V>(self, other: VoidOr<U>, f: F) -> VoidOr<V> {
        match (self, other) {
            (VoidOr::Known(left), VoidOr::Known(right)) => VoidOr::Known(f(left, right)),
            _ => VoidOr::Void,
        }
    }

    pub fn is_void(self) -> bool {
        matches!(self, VoidOr::Void)
    }
}

pub trait VoidState {
    /// True when the container has never held a claim. A tombstoned history is not void.
    fn is_void(&self) -> bool;
}

#[derive(Debug, Clone, Copy)]
pub struct HistoryView<'a> {
    pub history: &'a [Claim],
}

impl VoidState for HistoryView<'_> {
    fn is_void(&self) -> bool {
        self.history.is_empty()
    }
}

/// `history` is one subject's revisions, already limited to the sealed cut.
pub fn classify_presence(history: &[Claim]) -> Presence {
    let latest = history.iter().max_by_key(|claim| claim.revision());
    match latest {
        None => Presence::Void,
        Some(claim) if claim.tombstone() => Presence::Tombstoned {
            last: claim.revision(),
        },
        Some(claim) => Presence::Present(Box::new(claim.clone())),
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
    fn zip_with_propagates_void() {
        assert!(
            VoidOr::Known(1)
                .zip_with(VoidOr::<i32>::Void, |a, b| a + b)
                .is_void()
        );
        assert_eq!(
            VoidOr::Known(1).zip_with(VoidOr::Known(2), |a, b| a + b),
            VoidOr::Known(3)
        );
    }

    #[test]
    fn map_preserves_void() {
        assert!(VoidOr::<i32>::Void.map(|x| x + 1).is_void());
        assert_eq!(VoidOr::Known(2).map(|x| x + 1), VoidOr::Known(3));
    }

    #[test]
    fn three_presence_states() {
        assert!(matches!(classify_presence(&[]), Presence::Void));
        assert!(matches!(
            classify_presence(&[claim(1, false)]),
            Presence::Present(_)
        ));
        assert!(matches!(
            classify_presence(&[claim(1, false), claim(2, true)]),
            Presence::Tombstoned { .. }
        ));
    }

    #[test]
    fn emptied_history_is_not_void() {
        assert!(HistoryView { history: &[] }.is_void());
        assert!(
            !HistoryView {
                history: &[claim(1, true)]
            }
            .is_void()
        );
    }
}
