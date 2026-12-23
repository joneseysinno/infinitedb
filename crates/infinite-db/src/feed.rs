//! Resumable claim feed. A chunk is a slice of the ordered tail, never a gap.
//!
//! A stream opened at a cursor keeps pulling claims admitted after that cursor,
//! so a reader follows later commits without subscribing again.

use std::collections::BTreeSet;

use crate::claim::Claim;
use crate::ids::SpaceId;
use crate::index::feed::FeedEntry;
use crate::kind::Kind;
use crate::session::VersionVector;

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FeedError {
    BehindRetention {
        oldest_available: VersionVector,
    },
    /// Derivation did not apply the submitted batches before the deadline.
    NotCaughtUp,
}

impl std::fmt::Display for FeedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FeedError::BehindRetention { .. } => f.write_str("feed cursor is behind retention"),
            FeedError::NotCaughtUp => {
                f.write_str("feed index did not catch up before the deadline")
            }
        }
    }
}

impl std::error::Error for FeedError {}

/// Which claims a stream hands out: those in one of `scopes` and of one of
/// `kinds`. `None` leaves that side open.
///
/// A revision also passes when the one it replaced would have, so a delete
/// without the old kind and a claim that moved out of the scope are both
/// seen (D-050-69).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FeedFilter {
    pub scopes: Option<BTreeSet<SpaceId>>,
    pub kinds: Option<BTreeSet<Kind>>,
}

impl FeedFilter {
    pub fn scopes(scopes: impl IntoIterator<Item = SpaceId>) -> Self {
        Self {
            scopes: Some(scopes.into_iter().collect()),
            kinds: None,
        }
    }

    pub fn kinds(kinds: impl IntoIterator<Item = Kind>) -> Self {
        Self {
            scopes: None,
            kinds: Some(kinds.into_iter().collect()),
        }
    }

    pub fn and_kinds(mut self, kinds: impl IntoIterator<Item = Kind>) -> Self {
        self.kinds = Some(kinds.into_iter().collect());
        self
    }

    pub fn passes(&self, scope: SpaceId, kind: &Kind) -> bool {
        self.scopes
            .as_ref()
            .is_none_or(|scopes| scopes.contains(&scope))
            && self.kinds.as_ref().is_none_or(|kinds| kinds.contains(kind))
    }

    pub(crate) fn is_open(&self) -> bool {
        self.scopes.is_none() && self.kinds.is_none()
    }
}

/// One stretch of the feed: every key after the cursor it was pulled at.
pub(crate) struct Batch {
    /// In feed order: by session, then revision.
    pub keys: Vec<FeedEntry>,
    /// The cursor once all of `keys` are handed out.
    pub target: VersionVector,
}

/// Where a stream gets its keys and claims.
pub(crate) trait Source: Send {
    /// What is after `cursor` now. `None` when that cannot be told, and the
    /// stream then stays where it is.
    fn pull(&mut self, cursor: &VersionVector) -> Option<Batch>;
    fn resolve(&self, keys: &[FeedEntry]) -> Vec<Claim>;
}

/// Claims after a cursor, in chunks.
///
/// To page a long catch-up, take [`Self::next_chunk`], keep
/// [`Self::cursor`], and go on while [`Self::remaining`] is not zero. A
/// later subscribe at the kept cursor continues after that chunk.
pub struct FeedStream {
    /// Keys only: a chunk reads its own claims, so a page of a long backlog
    /// costs the page, not the backlog.
    pending: Vec<FeedEntry>,
    at: usize,
    /// The cursor before `pending`, and after it.
    base: VersionVector,
    target: VersionVector,
    source: Box<dyn Source>,
}

impl FeedStream {
    pub(crate) fn following(base: VersionVector, batch: Batch, source: Box<dyn Source>) -> Self {
        Self {
            pending: batch.keys,
            at: 0,
            base,
            target: batch.target,
            source,
        }
    }

    pub fn next_chunk(&mut self, n: usize) -> Vec<Claim> {
        let mut chunk = self.take_pending(n);
        if chunk.len() < n {
            self.pull_more();
            chunk.extend(self.take_pending(n - chunk.len()));
        }
        chunk
    }

    /// Claims already found and not handed out yet. Zero after a chunk
    /// means the stream has caught up.
    pub fn remaining(&self) -> usize {
        self.pending.len() - self.at
    }

    /// Where the stream has reached: everything handed out so far, and
    /// everything the subscribed cursor covered. Subscribing here continues
    /// with the next claim.
    ///
    /// The feed is ordered by session, so mid-way through a catch-up this
    /// is a place in the feed, not a moment in the ledger's history, and it
    /// can fall inside a commit. Once [`Self::remaining`] is zero it covers
    /// whole commits.
    pub fn cursor(&self) -> VersionVector {
        if self.remaining() == 0 {
            return self.target.clone();
        }
        let handed_out = &self.pending[..self.at];
        let Some(last) = handed_out.last() else {
            return self.base.clone();
        };
        let session = last.session;
        if self.base.folded_below() > session.0 {
            // Only sessions `base` names can have had claims so far.
            let mut cursor = self.base.clone();
            for key in handed_out {
                cursor.raise(key.session, key.revision);
            }
            return cursor;
        }
        // Every session below this one is finished: say so as the target
        // does, folded, rather than name each one the backlog went through.
        let mut sessions = self.target.sessions().clone();
        sessions.retain(|named, _| *named < session);
        sessions.extend(self.base.sessions().range(session..));
        sessions.insert(session, last.revision);
        VersionVector::from_sessions(sessions).with_folded(
            self.target.folded_below().min(session.0),
            self.target.folded_ceiling(),
        )
    }

    fn take_pending(&mut self, n: usize) -> Vec<Claim> {
        let end = self.at + n.min(self.remaining());
        let keys = &self.pending[self.at..end];
        self.at = end;
        if keys.is_empty() {
            return Vec::new();
        }
        self.source.resolve(keys)
    }

    /// Called with nothing pending, so the stream stands at `target`.
    fn pull_more(&mut self) {
        if let Some(batch) = self.source.pull(&self.target) {
            self.pending = batch.keys;
            self.at = 0;
            self.base = std::mem::replace(&mut self.target, batch.target);
        }
    }
}
