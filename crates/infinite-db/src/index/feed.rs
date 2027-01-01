//! Feed index: claims ordered by `(session, revision)`.
//!
//! Session logs are truncated at a checkpoint, so a resume cannot
//! replay retained log segments. The ordered index is the shape that still
//! answers "claims after this version vector".
//!
//! An entry is the claim's key, not its body (D-050-51): holding every body
//! here kept every sealed block's claims in memory however small the block
//! cache. Readers resolve keys through the shard views.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use imbl::OrdMap;

use super::shared_vec::SharedVec;

use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::packed_revision::{PackedId, PackedRevision};
use crate::saved::Saved;
use crate::session::VersionVector;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedEntry {
    pub session: SessionId,
    pub revision: RevisionId,
    pub id: NodeId,
}

impl FeedEntry {
    pub(crate) fn of(claim: &Claim) -> Self {
        Self {
            session: claim.session(),
            revision: claim.revision(),
            id: claim.id(),
        }
    }
}

#[derive(Debug, Clone)]
struct FeedRow {
    revision: PackedRevision,
    id: PackedId,
}

impl FeedRow {
    fn new(entry: &FeedEntry) -> Self {
        Self {
            revision: PackedRevision::new(entry.revision, entry.session, false),
            id: entry.id.into(),
        }
    }

    fn entry(&self) -> FeedEntry {
        FeedEntry {
            session: self.revision.session(),
            revision: self.revision.revision(),
            id: self.id.into(),
        }
    }
}

/// One session's rows.
///
/// Claims mostly arrive in order, so they are an append-only list and not a
/// tree, whose nodes appends leave half empty (D-050-83). One that comes
/// after a newer one goes to a tree of its own: putting it in its place in
/// the list would move the rest.
#[derive(Debug, Clone, Default)]
struct SessionFeed {
    rows: SharedVec<FeedRow>,
    late: OrdMap<RevisionId, FeedRow>,
}

impl SessionFeed {
    fn admit(&mut self, row: FeedRow) {
        let revision = row.revision.revision();
        let newest = self.rows.last().map(|last| last.revision.revision());
        if newest.is_none_or(|newest| newest < revision) {
            self.rows.push_back(row);
        } else if !self.in_order(revision) {
            self.late.insert(revision, row);
        }
    }

    fn in_order(&self, revision: RevisionId) -> bool {
        let at = self.through(revision);
        at > 0
            && self
                .rows
                .get(at - 1)
                .is_some_and(|row| row.revision.revision() == revision)
    }

    fn knows(&self, revision: RevisionId) -> bool {
        self.in_order(revision) || self.late.contains_key(&revision)
    }

    /// Rows in `rows` up to `revision`.
    fn through(&self, revision: RevisionId) -> usize {
        self.rows
            .partition_point(|row| row.revision.revision() <= revision)
    }

    fn newest(&self) -> Option<RevisionId> {
        // Nothing late is newer than the row it came after.
        self.rows.last().map(|row| row.revision.revision())
    }

    /// Entries newer than `seen`, in revision order.
    fn after(&self, seen: RevisionId) -> impl Iterator<Item = FeedEntry> + '_ {
        let mut rows = self.rows.iter_from(self.through(seen)).peekable();
        let late = (Bound::Excluded(seen), Bound::Unbounded);
        let mut late = self.late.range(late).map(|(_, row)| row).peekable();
        std::iter::from_fn(move || {
            let next = match (rows.peek(), late.peek()) {
                (Some(row), Some(other)) if other.revision.revision() < row.revision.revision() => {
                    late.next()
                }
                (Some(_), _) => rows.next(),
                (None, _) => late.next(),
            };
            next.map(FeedRow::entry)
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct FeedIndex {
    /// Per session, revisions in order. A following read starts at its
    /// cursor instead of scanning every retained claim. The parts share
    /// structure, so publishing a snapshot does not copy them.
    by_session: OrdMap<u32, SessionFeed>,
    floor: BTreeMap<u32, RevisionId>,
    /// The entries of sealed blocks (D-050-88). Some may be in memory too.
    saved: Option<Arc<Saved>>,
}

impl FeedIndex {
    pub fn from_claims(claims: &[Claim]) -> Self {
        let mut entries: Vec<FeedEntry> = claims.iter().map(FeedEntry::of).collect();
        entries.sort_unstable_by_key(|entry| (entry.session, entry.revision));
        Self::from_runs(vec![entries])
    }

    /// The feed of `runs`, each in feed order.
    pub(crate) fn from_runs(runs: Vec<Vec<FeedEntry>>) -> Self {
        let mut entries = runs.concat();
        // A stable sort finds the runs and merges them.
        entries.sort_by_key(|entry| (entry.session, entry.revision));
        entries.dedup_by_key(|entry| (entry.session, entry.revision));
        let mut index = Self::default();
        for session in entries.chunk_by(|a, b| a.session == b.session) {
            let feed = SessionFeed {
                rows: session.iter().map(FeedRow::new).collect(),
                late: OrdMap::new(),
            };
            index.by_session.insert(session[0].session.0, feed);
        }
        index
    }

    pub(crate) fn set_saved(&mut self, saved: Option<Arc<Saved>>) {
        self.saved = saved;
    }

    /// Add the saved entries newer than `seen` to `entries`, in feed order.
    fn with_saved(
        &self,
        mut entries: Vec<FeedEntry>,
        seen: impl Fn(SessionId) -> RevisionId,
    ) -> Vec<FeedEntry> {
        let Some(saved) = &self.saved else {
            return entries;
        };
        let floor = |session: SessionId| self.floor.get(&session.0).copied();
        let past = |session| seen(session).max(floor(session).unwrap_or(RevisionId::ZERO));
        entries.extend(saved.feed_after(past));
        entries.sort_by_key(|entry| (entry.session, entry.revision));
        entries.dedup_by_key(|entry| (entry.session, entry.revision));
        entries
    }

    pub fn admit_one(&mut self, claim: &Claim) {
        self.by_session
            .entry(claim.session().0)
            .or_default()
            .admit(FeedRow::new(&FeedEntry::of(claim)));
    }

    /// Whether the claim with this revision was admitted.
    pub(crate) fn knows(&self, session: SessionId, revision: RevisionId) -> bool {
        self.floor
            .get(&session.0)
            .is_some_and(|floor| revision <= *floor)
            || self
                .by_session
                .get(&session.0)
                .is_some_and(|feed| feed.knows(revision))
            || self
                .saved
                .as_ref()
                .is_some_and(|saved| saved.knows(session, revision))
    }

    pub fn set_floor(&mut self, floor: &VersionVector) {
        let present = self
            .by_session
            .iter()
            .filter_map(|(session, revisions)| Some((SessionId(*session), revisions.newest()?)));
        let mut newest: BTreeMap<SessionId, RevisionId> = BTreeMap::new();
        for (session, revision) in present.chain(self.saved.iter().flat_map(|saved| saved.newest()))
        {
            let held = newest.entry(session).or_insert(revision);
            *held = revision.max(*held);
        }
        self.floor = floor
            .materialize(newest)
            .iter()
            .map(|(session, rev)| (session.0, *rev))
            .collect();
        let mut kept = OrdMap::new();
        for (session, feed) in &self.by_session {
            let floor = self.floor.get(session).copied();
            let above = |row: &FeedRow| floor.is_none_or(|floor| row.revision.revision() > floor);
            let mut feed = feed.clone();
            feed.rows.retain(above);
            let late = feed.late.iter().filter(|(_, row)| above(row));
            feed.late = late.map(|(at, row)| (*at, row.clone())).collect();
            // What is late is after a row, so without rows nothing is left.
            if !feed.rows.is_empty() {
                kept.insert(*session, feed);
            }
        }
        self.by_session = kept;
    }

    pub fn floor_vector(&self) -> VersionVector {
        VersionVector::from_sessions(
            self.floor
                .iter()
                .map(|(&session, revision)| (SessionId(session), *revision))
                .collect(),
        )
    }

    /// Keys after `cursor`, in feed order. `Err` when `cursor` is older
    /// than the retention floor. No partial list.
    pub fn after(&self, cursor: &VersionVector) -> Result<Vec<FeedEntry>, VersionVector> {
        for (session, revision) in cursor.iter() {
            if let Some(floor) = self.floor.get(&session.0) {
                if revision < floor {
                    return Err(self.floor_vector());
                }
            }
        }
        let mut out = Vec::new();
        for (session, revisions) in &self.by_session {
            let seen = cursor.get(SessionId(*session)).unwrap_or(RevisionId::ZERO);
            out.extend(revisions.after(seen));
        }
        Ok(self.with_saved(out, |session| {
            cursor.get(session).unwrap_or(RevisionId::ZERO)
        }))
    }

    /// Keys of `session` from `first` to `last`, both included, in order.
    /// `Err` when some of them may be behind the retention floor.
    pub(crate) fn within(
        &self,
        session: SessionId,
        first: RevisionId,
        last: RevisionId,
    ) -> Result<Vec<FeedEntry>, VersionVector> {
        let floor = self.floor.get(&session.0);
        if floor.is_some_and(|floor| first <= *floor) {
            return Err(self.floor_vector());
        }
        let before = match first.stamp().pack().checked_sub(1) {
            Some(packed) => RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(packed)),
            None => RevisionId::ZERO,
        };
        let held = self.by_session.get(&session.0).into_iter();
        let mut entries: Vec<FeedEntry> = held
            .flat_map(|revisions| revisions.after(before).take_while(|at| at.revision <= last))
            .collect();
        if let Some(saved) = &self.saved {
            entries.extend(saved.feed_within(session, before, last));
            entries.sort_by_key(|entry| entry.revision);
            entries.dedup_by_key(|entry| entry.revision);
        }
        Ok(entries)
    }

    /// Keys the cut admits, in feed order. This is the stored feed, not a
    /// second copy rebuilt from every shard.
    pub fn admitted(&self, admits: impl Fn(SessionId, RevisionId) -> bool) -> Vec<FeedEntry> {
        let held = self
            .by_session
            .values()
            .flat_map(|revisions| revisions.after(RevisionId::ZERO))
            .collect();
        let mut entries = self.with_saved(held, |_| RevisionId::ZERO);
        entries.retain(|entry| admits(entry.session, entry.revision));
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::SpaceId;
    use crate::kind::Kind;

    #[test]
    fn late_claims_read_in_their_place() {
        let claim = |revision: u64| {
            Claim::new(
                NodeId::from_raw(u128::from(revision)),
                RevisionId::legacy(revision),
                SpaceId(1),
                Kind::new("member"),
            )
        };
        let mut feed = FeedIndex::default();
        // Every seventh first, then all of them: most are late, some twice.
        let early = (1..=30).map(|n| n * 7);
        for revision in early.chain(1..=210) {
            feed.admit_one(&claim(revision));
        }
        let read = |feed: &FeedIndex, seen: u64| -> Vec<u64> {
            let seen = [(SessionId(0), RevisionId::legacy(seen))].into();
            let entries = feed.after(&VersionVector::from_sessions(seen)).unwrap();
            let revisions = entries.iter().map(|entry| entry.revision);
            revisions
                .map(|revision| revision.legacy_sequence())
                .collect()
        };
        assert_eq!(read(&feed, 0), (1..=210).collect::<Vec<_>>());
        assert_eq!(read(&feed, 100), (101..=210).collect::<Vec<_>>());
        assert_eq!(feed.admitted(|_, _| true).len(), 210);
        assert!(feed.knows(SessionId(0), RevisionId::legacy(5)));
        assert!(!feed.knows(SessionId(0), RevisionId::legacy(211)));
        assert!(!feed.knows(SessionId(1), RevisionId::legacy(5)));
        let floor = [(SessionId(0), RevisionId::legacy(50))].into();
        feed.set_floor(&VersionVector::from_sessions(floor));
        assert_eq!(read(&feed, 50), (51..=210).collect::<Vec<_>>());
    }
}
