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
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::saved::ShardBase;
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

    /// Whether, in every session, a later span means a later record: then
    /// the newest revision that changed a scope names its newest record.
    fn is_in_order(&self) -> bool {
        self.by_session.values().all(|spans| {
            let in_order = |pair: &[(RevisionId, RevisionId, usize, RevisionId)]| {
                pair[0].1 < pair[1].0 && pair[0].2 < pair[1].2
            };
            spans.windows(2).all(in_order)
        })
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
/// `(id, revision)` order; `bases` hold those that are not in one.
///
/// A revision changes its own scope, and the scope the id was in before.
pub(crate) fn rebuild(
    runs: &[Vec<Claim>],
    bases: &[&ShardBase],
    spans: &[Span],
    threads: usize,
) -> Rebuilt {
    let index = SpanIndex::new(spans);
    let mut found = crate::parallel::map(threads, runs.iter().collect(), |claims| {
        let mut run = Changes::new(&index);
        for claim in claims {
            run.note(claim.id(), claim.scope(), claim.session(), claim.revision());
        }
        run.found
    });
    let in_order = index.is_in_order();
    found.extend(crate::parallel::map(threads, bases.to_vec(), |base| {
        let quick = in_order.then(|| from_catalogues(base, &index)).flatten();
        quick.unwrap_or_else(|| {
            let mut run = Changes::new(&index);
            base.for_each_history(|id, history| {
                for meta in &history {
                    run.note(id, meta.scope, meta.session(), meta.revision());
                }
            });
            run.found
        })
    }));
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

/// What the newest change of each scope in each session says. `None` when one
/// has no record, since an older one may, or a catalogue cannot be read.
fn from_catalogues(base: &ShardBase, index: &SpanIndex) -> Option<Rebuilt> {
    let mut records = BTreeMap::new();
    let mut all = true;
    let read = base.scope_changes(
        |scope, session, revision| match index.find(session, revision) {
            Some(record) => raise(&mut records, scope, record),
            None => all = false,
        },
    );
    (read.is_ok() && all).then(|| Rebuilt {
        records,
        unrecorded: BTreeMap::new(),
    })
}

/// Takes revisions in `(id, revision)` order.
struct Changes<'a> {
    index: &'a SpanIndex,
    found: Rebuilt,
    before: Option<(NodeId, SpaceId)>,
}

impl<'a> Changes<'a> {
    fn new(index: &'a SpanIndex) -> Self {
        Self {
            index,
            found: Rebuilt {
                records: BTreeMap::new(),
                unrecorded: BTreeMap::new(),
            },
            before: None,
        }
    }

    fn note(&mut self, id: NodeId, scope: SpaceId, session: SessionId, revision: RevisionId) {
        let left = self
            .before
            .replace((id, scope))
            .filter(|before| before.0 == id && before.1 != scope)
            .map(|before| before.1);
        let record = self.index.find(session, revision);
        for scope in std::iter::once(scope).chain(left) {
            match record {
                Some(record) => raise(&mut self.found.records, scope, record),
                None => raise(&mut self.found.unrecorded, scope, (revision, session)),
            }
        }
    }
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
