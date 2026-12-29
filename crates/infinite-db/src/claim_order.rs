//! Which of two revisions is newer (D-050-93).
//!
//! A [`RevisionId`] says two things. Its time says when the claim was made,
//! and its session number says where this ledger keeps it. An import gives
//! every claim a session of this ledger's own, so the number is private: two
//! ledgers with the same claims have other numbers for them. `RevisionId`'s
//! own order ends in that number. That is right for a storage key or a
//! cursor within a session, and wrong for "which value does this record
//! have", which every ledger with the same claims has to answer alike.
//!
//! [`ClaimOrder`] is the order for that question. It goes by time, and where
//! two times are equal, by who really wrote the claim, which every ledger
//! knows. A writer stamps above everything it has seen, so revisions of
//! equal time are ones whose writers did not know of each other. No answer
//! between them is more right than another; it only has to be one answer.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use arc_swap::ArcSwap;

use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::replica::{ReplicaId, Writer};

/// What a ledger knows of who wrote its sessions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Writers {
    /// This ledger. `None` until it first needed a name, which is before it
    /// first imported or exported anything.
    here: Option<ReplicaId>,
    /// The sessions imports brought. Every other is this ledger's own.
    imported: imbl::OrdMap<SessionId, Writer>,
}

impl Writers {
    fn of(&self, revision: RevisionId) -> Writer {
        let session = SessionId(revision.session());
        let imported = self.imported.get(&session).copied();
        imported.unwrap_or(Writer {
            replica: self.here.unwrap_or(ReplicaId(0)),
            session,
        })
    }
}

/// The order of a ledger's revisions from oldest to newest, the same on
/// every ledger that has them.
///
/// Get one from [`Database::claim_order`](crate::write::Database::claim_order).
/// It is cheap to clone and follows the ledger: it knows the writers of
/// claims imported later too. How two stored claims compare never changes.
///
/// The default knows no writers and compares equal times by session number.
/// That is right for claims of a ledger that never imported any.
#[derive(Debug, Clone, Default)]
pub struct ClaimOrder(Arc<ArcSwap<Writers>>);

impl PartialEq for ClaimOrder {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0.load().as_ref() == other.0.load().as_ref()
    }
}

impl Eq for ClaimOrder {}

impl ClaimOrder {
    pub(crate) fn new(
        here: Option<ReplicaId>,
        imported: impl IntoIterator<Item = (SessionId, Writer)>,
    ) -> Self {
        Self(Arc::new(ArcSwap::from_pointee(Writers {
            here,
            imported: imported.into_iter().collect(),
        })))
    }

    pub(crate) fn set_here(&self, here: ReplicaId) {
        self.0.rcu(|writers| Writers {
            here: Some(here),
            ..Writers::clone(writers)
        });
    }

    /// `writer` wrote what is in `session` from now on. Call this before a
    /// claim of that session is visible.
    pub(crate) fn note_imported(&self, added: &BTreeMap<Writer, SessionId>) {
        self.0.rcu(|writers| {
            let mut next = Writers::clone(writers);
            for (writer, session) in added {
                next.imported.insert(*session, *writer);
            }
            next
        });
    }

    /// Whether the ledger holds claims it imported. Only then can the order
    /// differ from that of the revisions themselves.
    pub fn has_imports(&self) -> bool {
        !self.0.load().imported.is_empty()
    }

    /// `Greater` when `a` is newer than `b`. `Equal` only for one and the
    /// same revision.
    pub fn compare(&self, a: RevisionId, b: RevisionId) -> Ordering {
        rough(a, b).then_with(|| self.compare_tied(a, b))
    }

    #[cold]
    fn compare_tied(&self, a: RevisionId, b: RevisionId) -> Ordering {
        if a == b {
            return Ordering::Equal;
        }
        let writers = self.0.load();
        let key = |revision: RevisionId| (writers.of(revision), revision.sequence());
        // A writer has one claim per stamp, so the last comparison is only
        // reached by a revision that is stored twice under two sessions.
        key(a).cmp(&key(b)).then_with(|| a.cmp(&b))
    }

    pub fn is_newer(&self, a: RevisionId, than: RevisionId) -> bool {
        self.compare(a, than) == Ordering::Greater
    }

    /// Sort `items` from oldest to newest.
    pub(crate) fn sort_by<T>(&self, items: &mut [T], revision: impl Fn(&T) -> RevisionId) {
        items.sort_by(|a, b| self.compare(revision(a), revision(b)));
    }

    /// The newest claim of each id, tombstones included, in id order.
    ///
    /// Functions that take claims and no ledger, such as
    /// [`traverse`](crate::traversal::traverse), compare equal times by
    /// session number. Give them this if the ledger imports claims.
    pub fn latest(&self, claims: &[Claim]) -> Vec<Claim> {
        let mut latest: BTreeMap<NodeId, &Claim> = BTreeMap::new();
        for claim in claims {
            let newest = latest.entry(claim.id()).or_insert(claim);
            if self.is_newer(claim.revision(), newest.revision()) {
                *newest = claim;
            }
        }
        latest.into_values().cloned().collect()
    }
}

/// The part of the order that needs no writer. `Equal` when two revisions
/// tie. Rows in [`ClaimOrder`] are in this order as well, so a revision can
/// be looked for among them without knowing who wrote it.
///
/// Legacy revisions of the one stream there once was are the same on every
/// ledger. They are before the others of their time, by their own number.
pub(crate) fn rough(a: RevisionId, b: RevisionId) -> Ordering {
    let key = |revision: RevisionId| {
        let stamp = revision.stamp();
        let own = match stamp.is_legacy_embedded() {
            true => (0, stamp.sequence),
            false => (1, 0),
        };
        (stamp.physical_ms, stamp.logical, own)
    };
    key(a).cmp(&key(b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hlc::HlcStamp;

    fn revision(logical: u16, session: u32, sequence: u32) -> RevisionId {
        RevisionId::from_stamp(HlcStamp {
            physical_ms: 1_700_000_000_000,
            logical,
            session,
            sequence,
        })
    }

    fn writer(replica: u128, session: u32) -> Writer {
        Writer {
            replica: ReplicaId(replica),
            session: SessionId(session),
        }
    }

    #[test]
    fn a_tie_goes_by_the_writer_and_not_by_the_session_number() {
        // Ledger 5 keeps what ledger 2 wrote in session 9; ledger 2 keeps
        // what ledger 5 wrote in session 9.
        let on_five = ClaimOrder::new(Some(ReplicaId(5)), [(SessionId(9), writer(2, 1))]);
        let on_two = ClaimOrder::new(Some(ReplicaId(2)), [(SessionId(9), writer(5, 1))]);
        let (own, other) = (revision(3, 1, 1), revision(3, 9, 1));
        assert!(on_five.is_newer(own, other));
        assert!(on_two.is_newer(other, own));
        // Time decides first.
        let later = revision(4, 9, 1);
        assert!(on_five.is_newer(later, own));
        assert!(on_two.is_newer(later, own));
    }

    #[test]
    fn rows_in_order_are_in_rough_order() {
        let order = ClaimOrder::new(
            Some(ReplicaId(5)),
            [(SessionId(7), writer(9, 1)), (SessionId(8), writer(1, 4))],
        );
        let mut all = vec![RevisionId::legacy(4), RevisionId::legacy(3)];
        for logical in [2, 1] {
            for session in [0, 8, 7, 3, 1] {
                all.push(revision(logical, session, 1));
                all.push(revision(logical, session, 2));
            }
        }
        order.sort_by(&mut all, |revision| *revision);
        assert!(all.windows(2).all(|pair| rough(pair[0], pair[1]).is_le()));
        let distinct = |pair: &[RevisionId]| order.is_newer(pair[1], pair[0]);
        assert!(all.windows(2).all(distinct));
    }

    #[test]
    fn without_writers_the_order_is_that_of_the_revisions() {
        let mut all: Vec<_> = (0..40u32)
            .map(|n| revision((n * 7 % 3) as u16, n * 5 % 4, n))
            .collect();
        let mut plain = all.clone();
        plain.sort();
        ClaimOrder::default().sort_by(&mut all, |revision| *revision);
        assert_eq!(all, plain);
    }
}
