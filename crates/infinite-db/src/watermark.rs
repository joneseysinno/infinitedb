//! Stable revision watermark for repeatable reads.
//!
//! Transplanted from 0.4.1 `engine/watermark.rs`. `stable_revision` is the
//! highest revision R such that every write at or below R has been applied or
//! abandoned. Allocation and registration happen under one lock.

use std::collections::{BTreeSet, VecDeque};

use crate::ids::RevisionId;
use crate::lock_audit::unwrap_lock;

/// A revision that could not be applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedRevision {
    pub revision: RevisionId,
    pub error: String,
}

/// Inclusive revision span from one [`RevisionWatermark::allocate_n`] call.
///
/// `nth` is defined for the session-0 legacy stream only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevisionRange {
    first: RevisionId,
    last: RevisionId,
}

impl RevisionRange {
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

    pub fn first(self) -> RevisionId {
        self.first
    }

    pub fn last(self) -> RevisionId {
        self.last
    }

    pub fn nth(self, index: u64) -> RevisionId {
        RevisionId::legacy(self.first.legacy_sequence() + index)
    }
}

#[derive(Debug)]
struct WatermarkState {
    allocated: RevisionId,
    outstanding: BTreeSet<RevisionId>,
    failed: VecDeque<FailedRevision>,
}

fn compute_stable(state: &WatermarkState) -> RevisionId {
    if state.outstanding.is_empty() {
        state.allocated
    } else {
        state
            .outstanding
            .first()
            .copied()
            .unwrap_or(RevisionId::ZERO)
            .predecessor()
    }
}

/// In-flight revisions and the highest durably applied revision of one session.
pub struct RevisionWatermark {
    state: std::sync::Mutex<WatermarkState>,
}

const MAX_FAILED_RECORDS: usize = 64;

impl RevisionWatermark {
    pub fn new(initial: u64) -> Self {
        Self {
            state: std::sync::Mutex::new(WatermarkState {
                allocated: RevisionId::legacy(initial),
                outstanding: BTreeSet::new(),
                failed: VecDeque::new(),
            }),
        }
    }

    pub fn allocate(&self) -> RevisionId {
        let mut state = unwrap_lock(&self.state);
        let rev = state.allocated.next_global();
        state.allocated = rev;
        state.outstanding.insert(rev);
        rev
    }

    pub fn allocate_n(&self, count: u64) -> RevisionRange {
        debug_assert!(count > 0, "allocate_n requires count > 0");
        let mut state = unwrap_lock(&self.state);
        let first = state.allocated.next_global();
        let last = RevisionId::legacy(first.legacy_sequence() + count - 1);
        state.allocated = last;
        let mut seq = first.legacy_sequence();
        while seq <= last.legacy_sequence() {
            state.outstanding.insert(RevisionId::legacy(seq));
            seq += 1;
        }
        RevisionRange { first, last }
    }

    pub fn allocated(&self) -> RevisionId {
        unwrap_lock(&self.state).allocated
    }

    pub fn set_revision(&self, value: u64) {
        unwrap_lock(&self.state).allocated = RevisionId::legacy(value);
    }

    /// Raise the allocation high-water without registering outstanding work.
    pub fn seed_allocated(&self, rev: RevisionId) {
        let mut state = unwrap_lock(&self.state);
        if rev > state.allocated {
            state.allocated = rev;
        }
    }

    /// Register an externally stamped revision as outstanding.
    pub fn register_outstanding(&self, rev: RevisionId) {
        let mut state = unwrap_lock(&self.state);
        state.outstanding.insert(rev);
        if rev > state.allocated {
            state.allocated = rev;
        }
    }

    /// Retire a whole commit under one lock. Retired one at a time, a
    /// vector captured in between would admit part of the commit (D-050-64).
    pub fn retire_all(&self, revs: impl IntoIterator<Item = RevisionId>) {
        let mut state = unwrap_lock(&self.state);
        for rev in revs {
            state.outstanding.remove(&rev);
        }
    }

    pub fn retire(&self, rev: RevisionId) {
        unwrap_lock(&self.state).outstanding.remove(&rev);
    }

    pub fn retire_failed(&self, rev: RevisionId, error: impl Into<String>) {
        let mut state = unwrap_lock(&self.state);
        state.outstanding.remove(&rev);
        if state.failed.len() >= MAX_FAILED_RECORDS {
            state.failed.pop_front();
        }
        state.failed.push_back(FailedRevision {
            revision: rev,
            error: error.into(),
        });
    }

    pub fn failed_revisions(&self) -> Vec<FailedRevision> {
        unwrap_lock(&self.state).failed.iter().cloned().collect()
    }

    pub fn take_failed(&self) -> Vec<FailedRevision> {
        unwrap_lock(&self.state).failed.drain(..).collect()
    }

    pub fn stable_revision(&self) -> RevisionId {
        compute_stable(&unwrap_lock(&self.state))
    }

    /// True while any allocated revision is neither retired nor failed.
    pub fn has_outstanding(&self) -> bool {
        !unwrap_lock(&self.state).outstanding.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn stable_with_non_dense_outstanding_ids() {
        let wm = RevisionWatermark::new(0);
        wm.allocate();
        wm.allocate();
        wm.allocate();
        wm.retire(RevisionId::legacy(1));
        wm.retire(RevisionId::legacy(3));
        assert_eq!(wm.stable_revision(), RevisionId::legacy(1));
        wm.retire(RevisionId::legacy(2));
        assert_eq!(wm.stable_revision(), RevisionId::legacy(3));
    }

    #[test]
    fn allocate_registers_before_stable_observes() {
        let wm = RevisionWatermark::new(0);
        let rev = wm.allocate();
        assert!(wm.stable_revision() < rev);
        wm.retire(rev);
        assert_eq!(wm.stable_revision(), rev);
    }

    #[test]
    fn failed_revision_does_not_hold_the_stable_ceiling() {
        let wm = RevisionWatermark::new(0);
        let rev = wm.allocate();
        wm.retire_failed(rev, "disk");
        assert_eq!(wm.stable_revision(), rev);
        assert_eq!(wm.take_failed().len(), 1);
        assert!(wm.failed_revisions().is_empty());
    }

    #[test]
    fn compute_stable_cases() {
        let empty = WatermarkState {
            allocated: RevisionId::legacy(5),
            outstanding: BTreeSet::new(),
            failed: VecDeque::new(),
        };
        assert_eq!(compute_stable(&empty), RevisionId::legacy(5));

        let with_gap = WatermarkState {
            allocated: RevisionId::legacy(3),
            outstanding: BTreeSet::from([RevisionId::legacy(2)]),
            failed: VecDeque::new(),
        };
        assert_eq!(compute_stable(&with_gap), RevisionId::legacy(1));

        let dense = WatermarkState {
            allocated: RevisionId::legacy(3),
            outstanding: BTreeSet::from([
                RevisionId::legacy(1),
                RevisionId::legacy(2),
                RevisionId::legacy(3),
            ]),
            failed: VecDeque::new(),
        };
        assert_eq!(compute_stable(&dense), RevisionId::ZERO);
    }

    #[test]
    fn revision_range_nth() {
        let range = RevisionRange::new(RevisionId::legacy(10), RevisionId::legacy(12));
        assert_eq!(range.nth(0), RevisionId::legacy(10));
        assert_eq!(range.nth(2), RevisionId::legacy(12));
    }

    #[test]
    fn allocation_registration_atomic_under_contention() {
        let wm = Arc::new(RevisionWatermark::new(0));
        let writer_wm = Arc::clone(&wm);
        let writer = thread::spawn(move || {
            for _ in 0..200 {
                let rev = writer_wm.allocate();
                assert!(writer_wm.stable_revision() < rev);
                writer_wm.retire(rev);
            }
        });
        for _ in 0..2_000 {
            let stable = wm.stable_revision();
            let allocated = wm.allocated();
            assert!(stable <= allocated);
        }
        writer.join().unwrap();
    }
}
