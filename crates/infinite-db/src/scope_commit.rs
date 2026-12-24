//! The last commit that changed each scope (D-050-64).
//!
//! A value derived from a scope stays right until the scope changes. Keep
//! the [`ScopeCommit`] it was derived at, and an equal one later means
//! nothing in the scope has changed since, across a restart and whoever
//! wrote.
//!
//! Nothing is stored for this. The claims name their scope, and
//! `commits.bin` names each commit's revisions and cut, so open works the
//! answers out again.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::ids::{RevisionId, SpaceId};
use crate::sealed_cut::SealedCut;
use crate::session::VersionVector;

/// The last commit that changed a scope.
///
/// Compare whole values. The session and revision name the commit. The
/// vector is needed as well because crash recovery may settle two commits
/// that overlapped in the other order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeCommit {
    /// The session that committed.
    pub session: SessionId,
    /// The commit's last revision.
    pub revision: RevisionId,
    /// What was committed once this commit was.
    pub vector: VersionVector,
}

impl ScopeCommit {
    /// The database as of this commit. What is derived from the scope at
    /// this cut belongs to exactly this value.
    pub fn cut(&self) -> SealedCut {
        SealedCut::from_vector(self.vector.clone())
    }
}

/// Last commit per scope. Shares structure, so publishing one is cheap.
pub(crate) type ScopeCommits = imbl::HashMap<SpaceId, Arc<ScopeCommit>>;

/// The revisions one commit record covers: session, first and last.
pub(crate) type Span = (SessionId, RevisionId, RevisionId);

/// Finds the commit record that covers a revision.
pub(crate) struct SpanIndex {
    /// Per session, by first revision: `(first, last, record, highest last
    /// so far)`. Spans of one session's own commits never overlap; spans of
    /// two imports can, and the highest last says when to stop looking.
    by_session: HashMap<SessionId, Vec<(RevisionId, RevisionId, usize, RevisionId)>>,
}

impl SpanIndex {
    pub(crate) fn new(spans: &[Span]) -> Self {
        let mut by_session: HashMap<SessionId, Vec<_>> = HashMap::new();
        for (record, (session, first, last)) in spans.iter().enumerate() {
            by_session
                .entry(*session)
                .or_default()
                .push((*first, *last, record, *last));
        }
        for spans in by_session.values_mut() {
            spans.sort_unstable();
            let mut highest = RevisionId::ZERO;
            for span in spans {
                highest = highest.max(span.1);
                span.3 = highest;
            }
        }
        Self { by_session }
    }

    /// The newest record covering `revision`.
    pub(crate) fn find(&self, session: SessionId, revision: RevisionId) -> Option<usize> {
        let spans = self.by_session.get(&session)?;
        let end = spans.partition_point(|span| span.0 <= revision);
        spans[..end]
            .iter()
            .rev()
            .take_while(|span| span.3 >= revision)
            .filter(|span| span.1 >= revision)
            .map(|span| span.2)
            .max()
    }
}

/// What open found: per scope, the record of its last commit.
pub(crate) struct Rebuilt {
    pub records: BTreeMap<SpaceId, usize>,
    /// Scopes with a claim no record covers, newer than any that one does:
    /// a ledger from before `commits.bin`. The newest such claim.
    pub unrecorded: BTreeMap<SpaceId, (RevisionId, SessionId)>,
}

/// Work out each scope's last commit from every claim and every commit
/// record's span. The claims come in lists that share no id, each in
/// `(id, revision)` order.
///
/// A revision changes its own scope, and the scope the id was in before.
pub(crate) fn rebuild(runs: &[Vec<Claim>], spans: &[Span], threads: usize) -> Rebuilt {
    let index = SpanIndex::new(spans);
    let found = crate::parallel::map(threads, runs.iter().collect(), |claims| {
        rebuild_run(claims, &index)
    });
    let mut out = Rebuilt {
        records: BTreeMap::new(),
        unrecorded: BTreeMap::new(),
    };
    for run in found {
        for (scope, record) in run.records {
            raise(&mut out.records, scope, record);
        }
        for (scope, found) in run.unrecorded {
            raise(&mut out.unrecorded, scope, found);
        }
    }
    let records = &out.records;
    out.unrecorded.retain(|scope, (revision, _)| {
        records
            .get(scope)
            .is_none_or(|record| spans[*record].2 < *revision)
    });
    out
}

fn raise<T: Ord + Copy>(newest: &mut BTreeMap<SpaceId, T>, scope: SpaceId, found: T) {
    let held = newest.entry(scope).or_insert(found);
    *held = found.max(*held);
}

fn rebuild_run(claims: &[Claim], index: &SpanIndex) -> Rebuilt {
    let mut out = Rebuilt {
        records: BTreeMap::new(),
        unrecorded: BTreeMap::new(),
    };
    let mut before: Option<&Claim> = None;
    for claim in claims {
        let left = before
            .filter(|before| before.id() == claim.id() && before.scope() != claim.scope())
            .map(Claim::scope);
        before = Some(claim);
        let record = index.find(claim.session(), claim.revision());
        for scope in std::iter::once(claim.scope()).chain(left) {
            match record {
                Some(record) => raise(&mut out.records, scope, record),
                None => raise(
                    &mut out.unrecorded,
                    scope,
                    (claim.revision(), claim.session()),
                ),
            }
        }
    }
    out
}

/// Scopes one published commit changed. `history` calls back with an id's
/// `(revision, scope)` rows, newest first, until told to stop.
pub(crate) fn changed_scopes(
    claims: &[Claim],
    mut history: impl FnMut(&Claim, &mut dyn FnMut(RevisionId, SpaceId) -> bool),
) -> BTreeSet<SpaceId> {
    let mut scopes = BTreeSet::new();
    for claim in claims {
        scopes.insert(claim.scope());
        history(claim, &mut |revision, scope| {
            if revision >= claim.revision() {
                return true;
            }
            scopes.insert(scope);
            false
        });
    }
    scopes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_spans_find_the_newest_record() {
        let rev = RevisionId::legacy;
        let (a, b) = (SessionId(1), SessionId(2));
        let index = SpanIndex::new(&[
            (a, rev(1), rev(9)),
            (a, rev(2), rev(3)),
            (b, rev(4), rev(4)),
            (a, rev(12), rev(14)),
        ]);
        assert_eq!(index.find(a, rev(1)), Some(0));
        assert_eq!(index.find(a, rev(2)), Some(1));
        assert_eq!(index.find(a, rev(8)), Some(0), "past a span nested in it");
        assert_eq!(index.find(a, rev(10)), None);
        assert_eq!(index.find(a, rev(13)), Some(3));
        assert_eq!(index.find(b, rev(4)), Some(2));
        assert_eq!(index.find(b, rev(5)), None);
    }
}
