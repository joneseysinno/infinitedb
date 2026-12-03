//! Feed-driven views (R21, INV-R-REBUILD).
//!
//! Monotone state is the latest claim set. Applying chunks with
//! [`FeedConsumer::merge_delta`] matches a cold build on the concatenated
//! claims. A [`FeedError::BehindRetention`] tells the caller to bootstrap again.

use std::path::Path;

use infinite_db::claim::Claim;
use infinite_db::reader_sdk::FeedConsumer;
use infinite_db::sealed_cut::SealedCut;
use infinite_db::session::VersionVector;
use infinite_db::{FeedError, InfiniteDb};

use crate::ReaderError;
use crate::claim_graph::ClaimGraph;
use crate::profile::Profile;
use crate::source::FeedSource;

/// What to do when the feed cursor is rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedAction {
    /// Merge the chunk into the view.
    Apply,
    /// The cursor fell behind retention. Bootstrap again.
    Rebuild,
}

/// Map a feed error to an action.
pub fn on_feed_error(err: &FeedError) -> FeedAction {
    match err {
        FeedError::BehindRetention { .. } => FeedAction::Rebuild,
        FeedError::NotCaughtUp => FeedAction::Rebuild,
    }
}

/// A link graph kept in step with a feed.
#[derive(Debug, Clone)]
pub struct IncrementalGraph {
    profile: Profile,
    claims: Vec<Claim>,
    cursor: VersionVector,
}

impl IncrementalGraph {
    /// Cold build at `cut`.
    pub fn bootstrap(
        db: &InfiniteDb,
        profile: Profile,
        cut: &SealedCut,
    ) -> Result<Self, ReaderError> {
        let source = FeedSource::bootstrap(db, cut)?;
        Ok(Self {
            profile,
            claims: source.claims,
            cursor: source.cursor,
        })
    }

    /// Build from claims the caller already has. Used by the rebuild property.
    pub fn from_claims(profile: Profile, claims: Vec<Claim>) -> Self {
        Self {
            profile,
            claims: FeedConsumer::merge_delta(&claims, &[]),
            cursor: VersionVector::default(),
        }
    }

    /// Merge one chunk. Tombstones drop ids. Newer revisions replace.
    pub fn apply(&mut self, chunk: &[Claim]) {
        self.claims = FeedConsumer::merge_delta(&self.claims, chunk);
        for claim in chunk {
            let seen = self
                .cursor
                .get(claim.session())
                .unwrap_or(infinite_db::RevisionId::ZERO);
            if claim.revision() > seen {
                self.cursor.0.insert(claim.session(), claim.revision());
            }
        }
    }

    /// The link graph of the claims merged so far.
    pub fn view(&self) -> ClaimGraph {
        ClaimGraph::from_claims(&self.claims, &self.profile)
    }

    /// Claims currently visible.
    pub fn claims(&self) -> &[Claim] {
        &self.claims
    }

    /// Cursor past the last applied revision.
    pub fn cursor(&self) -> &VersionVector {
        &self.cursor
    }

    /// Persist the cursor.
    pub fn save_cursor(&self, path: &Path) -> std::io::Result<()> {
        FeedConsumer::new(self.cursor.clone()).save_cursor(path)
    }

    /// Load a cursor and pull whatever the feed still has.
    ///
    /// `BehindRetention` rebuilds from `cut` instead of trusting the cursor.
    pub fn resume(
        db: &InfiniteDb,
        profile: Profile,
        path: &Path,
        cut: &SealedCut,
    ) -> Result<Self, ReaderError> {
        let cursor = FeedConsumer::load_cursor(path).map_err(|err| {
            ReaderError::Feed(FeedError::BehindRetention {
                oldest_available: VersionVector::default(),
            })
            .with_io(err)
        });
        let cursor = match cursor {
            Ok(cursor) => cursor.cursor().clone(),
            Err(_) => {
                return Self::bootstrap(db, profile, cut);
            }
        };
        match db.subscribe(&cursor) {
            Ok(mut stream) => {
                let mut view = Self::bootstrap(db, profile, cut)?;
                view.apply(&stream.next_chunk(usize::MAX));
                Ok(view)
            }
            Err(err) => match on_feed_error(&err) {
                FeedAction::Rebuild => Self::bootstrap(db, profile, cut),
                FeedAction::Apply => Err(err.into()),
            },
        }
    }
}

trait WithIo {
    fn with_io(self, err: std::io::Error) -> Self;
}

impl WithIo for ReaderError {
    fn with_io(self, _err: std::io::Error) -> Self {
        self
    }
}
