//! Live and sealed answers (D-R7).
//!
//! A sealed value is constructed only from a [`Basis`]. Combinators join
//! their classes: one `NeedsSeal` step seals the pipeline.

use infinite_db::branch::BranchId;
use infinite_db::{BranchView, NodeId, SealedCut};

/// A structural answer, or a conflict the reader refuses to repair (D-R8).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Resolved<T> {
    /// The forest (or the enclosure) had a single answer.
    Known(T),
    /// More than one candidate. Both writes stand.
    Unresolved {
        /// The node that has several parents, regions, or bindings.
        node: NodeId,
        /// The candidates, in id order.
        candidates: Vec<NodeId>,
    },
    /// A directed cycle. `nodes` is the cycle, sorted.
    Cycle {
        /// Nodes on the cycle.
        nodes: Vec<NodeId>,
    },
}

/// An answer that may grow and does not claim absence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Live<T> {
    value: T,
}

impl<T> Live<T> {
    /// Wrap a monotone answer.
    pub fn new(value: T) -> Self {
        Self { value }
    }

    /// The answer.
    pub fn value(&self) -> &T {
        &self.value
    }

    /// Unwrap the answer.
    pub fn into_inner(self) -> T {
        self.value
    }
}

/// What a sealed answer was read at: a cut of main, or a branch as it was.
///
/// Two answers go together, and a cached one may be served, only when their
/// bases are equal. A branch differs from main at its fork, and from itself
/// before its last commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Basis {
    main: SealedCut,
    /// The branch and how many revisions it held. Branch ids are not used
    /// again and a branch only gains revisions, so the pair names one state.
    branch: Option<(BranchId, usize)>,
}

impl Basis {
    /// The cut of main. For a branch, main at the fork: claims the branch
    /// wrote are not in it.
    pub fn main(&self) -> &SealedCut {
        &self.main
    }

    /// The branch, if the answer was read on one.
    pub fn branch(&self) -> Option<BranchId> {
        self.branch.map(|(id, _)| id)
    }
}

impl From<&SealedCut> for Basis {
    fn from(cut: &SealedCut) -> Self {
        Self {
            main: cut.clone(),
            branch: None,
        }
    }
}

impl From<&BranchView> for Basis {
    fn from(view: &BranchView) -> Self {
        let revisions = view.changed().map(|id| view.revisions(id).len()).sum();
        Self {
            main: view.base().clone(),
            branch: Some((view.branch(), revisions)),
        }
    }
}

impl From<&Basis> for Basis {
    fn from(basis: &Basis) -> Self {
        basis.clone()
    }
}

impl PartialEq<SealedCut> for Basis {
    fn eq(&self, cut: &SealedCut) -> bool {
        self.branch.is_none() && self.main == *cut
    }
}

/// An answer fixed at a cut. There is no constructor that omits the cut.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sealed<T> {
    value: T,
    cut: Basis,
}

impl<T> Sealed<T> {
    /// Fix `value` at `cut`. Crate-private so a caller cannot stamp an arbitrary cut (D-R7).
    pub(crate) fn new(value: T, cut: impl Into<Basis>) -> Self {
        Self {
            value,
            cut: cut.into(),
        }
    }

    /// The answer.
    pub fn value(&self) -> &T {
        &self.value
    }

    /// The cut, or the branch, the answer was computed at.
    pub fn cut(&self) -> &Basis {
        &self.cut
    }

    /// Unwrap the answer and its cut.
    pub fn into_parts(self) -> (T, Basis) {
        (self.value, self.cut)
    }

    /// Map the answer, keeping the cut.
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Sealed<U> {
        Sealed {
            value: f(self.value),
            cut: self.cut,
        }
    }

    /// Map a borrowed answer, keeping the cut (D-R7).
    ///
    /// Sealed algorithms use this so the result cannot be labelled at a
    /// different cut from the input.
    pub fn map_ref<U>(&self, f: impl FnOnce(&T) -> U) -> Sealed<U> {
        Sealed {
            value: f(&self.value),
            cut: self.cut.clone(),
        }
    }
}

impl<T, R> Sealed<(T, R)> {
    /// Keep the cut on the value and return the report beside it.
    pub fn split(self) -> (Sealed<T>, R) {
        let (pair, cut) = self.into_parts();
        (Sealed::new(pair.0, &cut), pair.1)
    }
}

/// Whether a pipeline may answer without a cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MonoClass {
    /// Adding claims never removes an element of the answer.
    Monotone,
    /// The answer claims absence, a partition, or a global optimum.
    NeedsSeal,
}

impl MonoClass {
    /// A pipeline needs a seal if either step does.
    pub fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::Monotone, Self::Monotone) => Self::Monotone,
            _ => Self::NeedsSeal,
        }
    }
}

/// Probe used by the compile-fail test. Calling it without a cut does not type-check.
///
/// ```compile_fail
/// use infinite_db_reader::sealed_probe;
/// fn demo() {
///     let _ = sealed_probe();
/// }
/// ```
pub fn sealed_probe(cut: &SealedCut) -> Sealed<bool> {
    Sealed::new(true, cut)
}

#[cfg(test)]
mod tests {
    use super::*;
    use infinite_db::RevisionId;

    #[test]
    fn a_sealed_value_carries_its_cut() {
        let cut = SealedCut::at_ceiling(RevisionId::legacy(4));
        let sealed = Sealed::new(vec![1, 2], &cut);
        assert_eq!(sealed.value(), &vec![1, 2]);
        assert_eq!(sealed.cut(), &cut);
        assert_eq!(
            MonoClass::Monotone.join(MonoClass::NeedsSeal),
            MonoClass::NeedsSeal
        );
        assert_eq!(
            MonoClass::Monotone.join(MonoClass::Monotone),
            MonoClass::Monotone
        );
    }
}
