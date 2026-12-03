//! Where a read's claims come from.
//!
//! All three sources yield the latest non-tombstoned revision of each id,
//! using [`FeedConsumer::merge_delta`].

use infinite_db::claim::Claim;
use infinite_db::kind::Kind;
use infinite_db::reader_sdk::FeedConsumer;
use infinite_db::sealed_cut::SealedCut;
use infinite_db::session::VersionVector;
use infinite_db::{FeedError, InfiniteDb, NodeId, SpaceId};

use crate::ReaderError;

/// Latest non-tombstoned revision of each id.
pub fn latest(claims: &[Claim]) -> Vec<Claim> {
    FeedConsumer::merge_delta(claims, &[])
}

/// Claims admitted by a cut, optionally restricted to scopes.
#[derive(Debug, Clone)]
pub struct CutSource {
    /// The cut the claims are admitted by.
    pub cut: SealedCut,
    /// `None` reads every scope.
    pub scopes: Option<Vec<SpaceId>>,
}

impl CutSource {
    /// Load through `bootstrap`, then keep the latest live revision of each id.
    pub fn load(&self, db: &InfiniteDb) -> Result<Vec<Claim>, ReaderError> {
        let (base, _) = db.bootstrap(&self.cut)?;
        let mut claims = FeedConsumer::merge_delta(&base, &[]);
        if let Some(scopes) = &self.scopes {
            claims.retain(|claim| scopes.contains(&claim.scope()));
        }
        Ok(claims)
    }
}

/// Claims a frame admits in one scope at a cut.
#[derive(Debug, Clone)]
pub struct FrameSource {
    /// Registered frame.
    pub frame: infinite_db::FrameId,
    /// Testimony scope.
    pub scope: SpaceId,
    /// Cut passed to the frame query.
    pub cut: SealedCut,
}

impl FrameSource {
    /// Every claim the frame resolves in this scope.
    ///
    /// Frame definitions and judgments are not testimony, so they are absent
    /// here even when [`CutSource`] still returns them.
    pub fn load(&self, db: &InfiniteDb) -> Result<Vec<Claim>, ReaderError> {
        let resolved = db.inner().query_frame(self.frame, self.scope, &self.cut)?;
        let claims: Vec<Claim> = resolved.into_iter().map(|row| row.claim).collect();
        Ok(FeedConsumer::merge_delta(&claims, &[]))
    }

    /// One kind, through `iterate_kind`.
    pub fn load_kind(&self, db: &InfiniteDb, kind: &Kind) -> Result<Vec<Claim>, ReaderError> {
        let claims = db.iterate_kind(self.frame, self.scope, kind, &self.cut)?;
        Ok(FeedConsumer::merge_delta(&claims, &[]))
    }
}

/// A live tail merged onto a snapshot.
#[derive(Debug, Clone)]
pub struct FeedSource {
    /// Latest live claims merged so far.
    pub claims: Vec<Claim>,
    /// Cursor past the last merged revision of each session.
    pub cursor: VersionVector,
}

impl FeedSource {
    /// Bootstrap at `cut`. The cursor is the cut's vector.
    pub fn bootstrap(db: &InfiniteDb, cut: &SealedCut) -> Result<Self, ReaderError> {
        let consumer = FeedConsumer::new(cut.vector().clone());
        let (base, _) = consumer.bootstrap(db.inner(), cut)?;
        Ok(Self {
            claims: FeedConsumer::merge_delta(&base, &[]),
            cursor: cut.vector().clone(),
        })
    }

    /// Merge one feed chunk. Tombstones drop their id. Newer revisions replace.
    pub fn apply_chunk(&mut self, chunk: &[Claim]) {
        for claim in chunk {
            let seen = self
                .cursor
                .get(claim.session())
                .unwrap_or(infinite_db::RevisionId::ZERO);
            if claim.revision() > seen {
                self.cursor.0.insert(claim.session(), claim.revision());
            }
        }
        self.claims = FeedConsumer::merge_delta(&self.claims, chunk);
    }

    /// Persist the cursor with [`FeedConsumer::save_cursor`].
    pub fn save_cursor(&self, path: &std::path::Path) -> std::io::Result<()> {
        FeedConsumer::new(self.cursor.clone()).save_cursor(path)
    }

    /// Cursor previously written by [`Self::save_cursor`].
    pub fn load_cursor(path: &std::path::Path) -> std::io::Result<VersionVector> {
        Ok(FeedConsumer::load_cursor(path)?.cursor().clone())
    }

    /// Subscribe from `cursor`. `BehindRetention` tells the caller to bootstrap again.
    pub fn pull(db: &InfiniteDb, cursor: &VersionVector) -> Result<Vec<Claim>, FeedError> {
        let mut stream = db.subscribe(cursor)?;
        Ok(stream.next_chunk(usize::MAX))
    }
}

/// Claim ids in `claims`, sorted.
pub fn ids_of(claims: &[Claim]) -> Vec<NodeId> {
    let mut ids: Vec<NodeId> = claims.iter().map(Claim::id).collect();
    ids.sort();
    ids
}

#[cfg(test)]
mod tests {
    use super::*;
    use infinite_db::frame::{AssertionScope, FrameDefinition};
    use infinite_db::{FrameId, InfiniteDb, Kind, NodeId, RevisionId, SpaceId};
    use std::time::Duration;

    fn item(id: u128, byte: u8) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("item"),
        )
        .with_payload(vec![byte])
    }

    fn open() -> (tempfile::TempDir, InfiniteDb) {
        let dir = tempfile::tempdir().unwrap();
        let db = InfiniteDb::open(dir.path()).unwrap();
        (dir, db)
    }

    fn frame_on(db: &InfiniteDb, session: &infinite_db::WriteSession) {
        db.inner()
            .register_frame(
                session,
                FrameDefinition {
                    id: FrameId(1),
                    name: "read".into(),
                    assertion_scope: AssertionScope::Spaces(vec![SpaceId(1)]),
                    judgment_overlay: vec![],
                    default_as_of: None,
                },
            )
            .unwrap();
    }

    #[test]
    fn the_three_sources_agree_and_follow_revisions() {
        let (_dir, db) = open();
        let session = db.open_session().unwrap();
        frame_on(&db, &session);
        db.assert_claim(&session, item(1, 1)).unwrap();
        db.assert_claim(&session, item(2, 2)).unwrap();
        db.commit(&session).unwrap();
        let session = db.open_session().unwrap();
        db.assert_claim(&session, item(1, 9)).unwrap();
        db.commit(&session).unwrap();
        let cut = db.seal(Duration::from_secs(5)).unwrap();

        let cut_claims = CutSource {
            cut: cut.clone(),
            scopes: Some(vec![SpaceId(1)]),
        }
        .load(&db)
        .unwrap();
        let frame_claims = FrameSource {
            frame: FrameId(1),
            scope: SpaceId(1),
            cut: cut.clone(),
        }
        .load(&db)
        .unwrap();
        let feed = FeedSource::bootstrap(&db, &cut).unwrap();
        let kind = Kind::new("item");
        let by_kind = FrameSource {
            frame: FrameId(1),
            scope: SpaceId(1),
            cut: cut.clone(),
        }
        .load_kind(&db, &kind)
        .unwrap();

        let items = |claims: &[Claim]| {
            claims
                .iter()
                .filter(|claim| claim.kind().as_str() == "item")
                .cloned()
                .collect::<Vec<_>>()
        };
        let cut_items = items(&cut_claims);
        let frame_items = items(&frame_claims);
        let feed_items = items(&feed.claims);
        assert_eq!(ids_of(&cut_items), ids_of(&frame_items));
        assert_eq!(ids_of(&cut_items), ids_of(&feed_items));
        assert_eq!(ids_of(&cut_items), ids_of(&by_kind));
        let first = cut_items
            .iter()
            .find(|claim| claim.id() == NodeId::from_raw(1))
            .unwrap();
        assert_eq!(first.payload(), &[9]);

        let session = db.open_session().unwrap();
        db.tombstone(&session, NodeId::from_raw(2), SpaceId(1), Kind::new("item"))
            .unwrap();
        db.commit(&session).unwrap();
        let later = db.seal(Duration::from_secs(5)).unwrap();
        let after = CutSource {
            cut: later.clone(),
            scopes: None,
        }
        .load(&db)
        .unwrap();
        assert!(after.iter().all(|claim| claim.id() != NodeId::from_raw(2)));
        let framed = FrameSource {
            frame: FrameId(1),
            scope: SpaceId(1),
            cut: later.clone(),
        }
        .load(&db)
        .unwrap();
        assert!(framed.iter().all(|claim| claim.id() != NodeId::from_raw(2)));
        let fed = FeedSource::bootstrap(&db, &later).unwrap();
        assert!(
            fed.claims
                .iter()
                .all(|claim| claim.id() != NodeId::from_raw(2))
        );
    }
}
