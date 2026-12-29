//! Where a read's claims come from.
//!
//! Visible claims are the non-tombstoned winners of a join over claim id.
//! The join keeps the newest revision by the ledger's [`ClaimOrder`], then the
//! greatest `(tombstone, session, encoding)`, so chunk order cannot resurrect
//! a tombstone (INV-R-REBUILD), and every ledger with the same claims keeps
//! the same one (D-R20).

use std::cmp::Ordering;
use std::collections::BTreeMap;

use infinite_db::claim::Claim;
use infinite_db::claim_codec;
use infinite_db::kind::Kind;
use infinite_db::reader_sdk::FeedConsumer;
use infinite_db::sealed_cut::SealedCut;
use infinite_db::session::VersionVector;
use infinite_db::{BranchView, ClaimOrder, FeedError, InfiniteDb, NodeId, ReadView, SpaceId};

use crate::ReaderError;
use crate::mono::Basis;

/// Claims [`SealedCut::admits`] has already filtered. Family constructors that
/// seal a view take this, not a raw slice (D-R7).
#[derive(Debug, Clone)]
pub struct Admitted {
    claims: Vec<Claim>,
    cut: Basis,
}

impl Admitted {
    /// The admitted claims, latest live revision of each id.
    pub fn claims(&self) -> &[Claim] {
        &self.claims
    }

    /// The cut, or the branch, that admitted these claims.
    pub fn cut(&self) -> &Basis {
        &self.cut
    }

    /// Claims that already came from a source at `cut`: a [`SealedCut`], a
    /// [`BranchView`], or the [`Self::cut`] of what was loaded.
    ///
    /// The caller promises the slice is latest-live and already admitted.
    /// This does not run [`SealedCut::admits`] again.
    pub fn from_cut_claims(claims: Vec<Claim>, cut: impl Into<Basis>) -> Self {
        let mut claims = claims;
        claims.sort_by_key(Claim::id);
        Self {
            claims,
            cut: cut.into(),
        }
    }
}

impl std::ops::Deref for Admitted {
    type Target = [Claim];

    fn deref(&self) -> &Self::Target {
        &self.claims
    }
}

/// Keep claims `cut` admits, then the latest live revision of each id.
///
/// [`admit_in`] is for claims of a ledger that imports from others.
pub fn admit(claims: &[Claim], cut: &SealedCut) -> Admitted {
    admit_in(claims, cut, &ClaimOrder::default())
}

/// [`admit`] in the order of the ledger the claims are from, which is
/// `db.claim_order()`.
pub fn admit_in(claims: &[Claim], cut: &SealedCut, order: &ClaimOrder) -> Admitted {
    let kept: Vec<Claim> = claims
        .iter()
        .filter(|claim| cut.admits(claim))
        .cloned()
        .collect();
    Admitted {
        claims: latest_in(&kept, order),
        cut: cut.into(),
    }
}

/// Latest non-tombstoned revision of each id.
///
/// Tombstones stay in the join until this filter, so an older live revision
/// cannot return after its tombstone has been seen.
///
/// Claims alone do not say which of two with equal times is newer on every
/// ledger. For more than one revision of an id from a ledger that imports
/// from others, use [`latest_in`].
pub fn latest(claims: &[Claim]) -> Vec<Claim> {
    latest_in(claims, &ClaimOrder::default())
}

/// [`latest`] in the order of the ledger the claims are from, which is
/// `db.claim_order()` (D-R20).
pub fn latest_in(claims: &[Claim], order: &ClaimOrder) -> Vec<Claim> {
    visible(&join_all(claims, order))
}

/// Join every claim. The greatest rank wins. Tombstones are values.
pub(crate) fn join_all(claims: &[Claim], order: &ClaimOrder) -> BTreeMap<NodeId, Claim> {
    let mut by_id = BTreeMap::new();
    for claim in claims {
        join_claim(&mut by_id, claim, order);
    }
    by_id
}

/// Returns whether `claim` is now the one kept.
pub(crate) fn join_claim(
    by_id: &mut BTreeMap<NodeId, Claim>,
    claim: &Claim,
    order: &ClaimOrder,
) -> bool {
    let current = by_id.get(&claim.id());
    let replaces = current.is_none_or(|current| claim_beats(claim, current, order));
    if replaces {
        by_id.insert(claim.id(), claim.clone());
    }
    replaces
}

/// Strict total order: the ledger's order of revisions, then tombstone, then session, then encoding.
///
/// The encoding is computed only when the first three fields tie.
fn claim_beats(incoming: &Claim, current: &Claim, order: &ClaimOrder) -> bool {
    let key = |claim: &Claim| (claim.tombstone(), claim.session().0);
    let newer = order.compare(incoming.revision(), current.revision());
    match newer.then_with(|| key(incoming).cmp(&key(current))) {
        Ordering::Greater => true,
        Ordering::Less => false,
        Ordering::Equal => claim_codec::encode_claim(incoming) > claim_codec::encode_claim(current),
    }
}

pub(crate) fn visible(by_id: &BTreeMap<NodeId, Claim>) -> Vec<Claim> {
    let mut out: Vec<Claim> = by_id
        .values()
        .filter(|claim| !claim.tombstone())
        .cloned()
        .collect();
    out.sort_by_key(Claim::id);
    out
}

/// Keep `claims` sorted by id. Insert, replace, or drop one winner.
fn sync_visible(claims: &mut Vec<Claim>, id: NodeId, winner: Option<&Claim>) {
    match claims.binary_search_by_key(&id, Claim::id) {
        Ok(at) => match winner {
            Some(claim) if !claim.tombstone() => claims[at] = claim.clone(),
            _ => {
                claims.remove(at);
            }
        },
        Err(at) => {
            if let Some(claim) = winner {
                if !claim.tombstone() {
                    claims.insert(at, claim.clone());
                }
            }
        }
    }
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
    /// Load the latest live revision of each id at the cut.
    ///
    /// When [`Self::scopes`] is set, each scope is read through `live_ids`
    /// and `fetch_latest`. An unscoped load still bootstraps the cut.
    pub fn load(&self, db: &InfiniteDb) -> Result<Admitted, ReaderError> {
        let claims = if let Some(scopes) = &self.scopes {
            load_scopes(db, ReadView::Sealed(&self.cut), scopes)
        } else {
            let (base, _) = db.bootstrap(&self.cut)?;
            latest_in(&base, &db.inner().claim_order())
        };
        Ok(Admitted {
            claims,
            cut: (&self.cut).into(),
        })
    }

    /// Load the latest live claims of `scopes` as `branch` has them.
    pub fn load_branch(db: &InfiniteDb, branch: &BranchView, scopes: &[SpaceId]) -> Admitted {
        Admitted {
            claims: load_scopes(db, ReadView::Branch(branch), scopes),
            cut: branch.into(),
        }
    }
}

/// Nodes in `node_scopes`, plus relationships whose every end is one of those nodes.
///
/// Relationship claims may live in another scope. The load walks `incident`
/// from the node ids, so it does not scan every relationship in the ledger.
#[derive(Debug, Clone)]
pub struct EndScopeSource {
    /// The cut the claims are admitted by.
    pub cut: SealedCut,
    /// Scopes whose live nodes seed the read.
    pub node_scopes: Vec<SpaceId>,
}

impl EndScopeSource {
    /// Load node claims and the relationships that stay inside those nodes.
    ///
    /// A relationship may end on another relationship. Accepting one makes
    /// its id an endpoint others can use, so the load runs to a fixpoint:
    /// the answer does not depend on id order (M10).
    pub fn load(&self, db: &InfiniteDb) -> Result<Admitted, ReaderError> {
        let claims = Self::claims_at(db, ReadView::Sealed(&self.cut), &self.node_scopes)?;
        Ok(Admitted::from_cut_claims(claims, &self.cut))
    }

    /// [`Self::load`], as `branch` has the nodes and relationships.
    pub fn load_branch(
        db: &InfiniteDb,
        branch: &BranchView,
        node_scopes: &[SpaceId],
    ) -> Result<Admitted, ReaderError> {
        let claims = Self::claims_at(db, ReadView::Branch(branch), node_scopes)?;
        Ok(Admitted::from_cut_claims(claims, branch))
    }

    fn claims_at(
        db: &InfiniteDb,
        view: ReadView<'_>,
        node_scopes: &[SpaceId],
    ) -> Result<Vec<Claim>, ReaderError> {
        use std::collections::{BTreeMap, BTreeSet};
        let mut claims = load_scopes(db, view, node_scopes);
        let mut ids: BTreeSet<NodeId> = claims.iter().map(Claim::id).collect();
        let mut frontier: Vec<NodeId> = ids.iter().copied().collect();
        let mut seen_edges: BTreeSet<NodeId> = BTreeSet::new();
        // Relationships that name ids not admitted, with how many, and which
        // relationships wait for each id. Admitting an id settles only those.
        let mut pending: BTreeMap<NodeId, (Claim, usize)> = BTreeMap::new();
        let mut waiting: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
        while let Some(id) = frontier.pop() {
            for (edge, _) in db.incident(id, None, None, view)? {
                if !seen_edges.insert(edge) {
                    continue;
                }
                let Some(claim) = db.fetch_latest(edge, view) else {
                    continue;
                };
                if claim.endpoints().is_empty() {
                    continue;
                }
                let missing: BTreeSet<NodeId> = claim
                    .endpoints()
                    .iter()
                    .map(|end| end.node())
                    .filter(|end| !ids.contains(end))
                    .collect();
                let mut ready = Vec::new();
                if missing.is_empty() {
                    ready.push(claim);
                } else {
                    for end in &missing {
                        waiting.entry(*end).or_default().push(edge);
                    }
                    pending.insert(edge, (claim, missing.len()));
                }
                while let Some(claim) = ready.pop() {
                    let admitted = claim.id();
                    claims.push(claim);
                    if !ids.insert(admitted) {
                        continue;
                    }
                    frontier.push(admitted);
                    for waiter in waiting.remove(&admitted).unwrap_or_default() {
                        let (_, missing) = pending.get_mut(&waiter).expect("waiter is pending");
                        *missing -= 1;
                        if *missing == 0 {
                            ready.extend(pending.remove(&waiter).map(|(claim, _)| claim));
                        }
                    }
                }
            }
        }
        claims.sort_by_key(Claim::id);
        claims.dedup_by_key(|claim| claim.id());
        Ok(claims)
    }
}

fn load_scopes(db: &InfiniteDb, view: ReadView<'_>, scopes: &[SpaceId]) -> Vec<Claim> {
    let mut claims = Vec::new();
    for scope in scopes {
        for id in db.live_ids(*scope, None, view) {
            if let Some(claim) = db.fetch_latest(id, view) {
                claims.push(claim);
            }
        }
    }
    claims.sort_by_key(Claim::id);
    claims.dedup_by_key(|claim| claim.id());
    claims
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
    pub fn load(&self, db: &InfiniteDb) -> Result<Admitted, ReaderError> {
        let resolved = db.inner().query_frame(self.frame, self.scope, &self.cut)?;
        let claims: Vec<Claim> = resolved.into_iter().map(|row| row.claim).collect();
        Ok(Admitted {
            claims: latest_in(&claims, &db.inner().claim_order()),
            cut: (&self.cut).into(),
        })
    }

    /// One kind, through `iterate_kind`.
    pub fn load_kind(&self, db: &InfiniteDb, kind: &Kind) -> Result<Admitted, ReaderError> {
        let claims = db.iterate_kind(self.frame, self.scope, kind, &self.cut)?;
        Ok(Admitted {
            claims: latest_in(&claims, &db.inner().claim_order()),
            cut: (&self.cut).into(),
        })
    }
}

/// A chunk that changes more than one in `REBUILD_RATIO` visible claims
/// rebuilds [`FeedSource::claims`] instead of shifting it per id.
const REBUILD_RATIO: usize = 16;

/// A live tail merged onto a snapshot.
#[derive(Debug, Clone)]
pub struct FeedSource {
    by_id: BTreeMap<NodeId, Claim>,
    /// Latest live claims merged so far. Tombstones are absent here and kept in the join.
    pub claims: Vec<Claim>,
    /// Cursor past the last merged revision of each session.
    pub cursor: VersionVector,
    order: ClaimOrder,
}

impl FeedSource {
    /// Bootstrap at `cut`. The cursor is the cut's vector.
    pub fn bootstrap(db: &InfiniteDb, cut: &SealedCut) -> Result<Self, ReaderError> {
        let consumer = FeedConsumer::new(cut.vector().clone());
        let (base, _) = consumer.bootstrap(db.inner(), cut)?;
        let mut source = Self {
            by_id: BTreeMap::new(),
            claims: Vec::new(),
            cursor: cut.vector().clone(),
            order: db.inner().claim_order(),
        };
        source.apply_chunk(&base);
        Ok(source)
    }

    /// Silent, buried or present for `id` in what has been merged so far.
    ///
    /// [`Self::claims`] holds only present claims; the join also remembers
    /// buried ids, so a lens can show a buried item as buried rather than
    /// as never written (D-050-39).
    pub fn presence(&self, id: NodeId) -> infinite_db::Presence {
        infinite_db::presence::latest_presence(self.by_id.get(&id).cloned())
    }

    /// Ids whose latest merged revision is a tombstone, in id order.
    pub fn buried(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.by_id
            .iter()
            .filter(|(_, claim)| claim.tombstone())
            .map(|(id, _)| *id)
    }

    /// Merge one feed chunk. The join keeps tombstones, so a later older revision cannot return.
    ///
    /// Only ids whose winning claim changes are touched in [`Self::claims`].
    /// The returned ids are those winners, including ids that became tombstones.
    ///
    /// Cost is O(chunk log n) for the join. [`Self::claims`] is a sorted
    /// `Vec`, so each changed id costs a shift there; once a chunk changes
    /// more than a small fraction of it, the `Vec` is rebuilt from the join
    /// in one O(n) pass instead. A bootstrap is one such chunk, so it is
    /// O(n log n), not O(n²) (H6).
    pub fn apply_chunk(&mut self, chunk: &[Claim]) -> Vec<NodeId> {
        let mut changed = Vec::new();
        for claim in chunk {
            let seen = self
                .cursor
                .get(claim.session())
                .unwrap_or(infinite_db::RevisionId::ZERO);
            if claim.revision() > seen {
                self.cursor.insert(claim.session(), claim.revision());
            }
            if !join_claim(&mut self.by_id, claim, &self.order) {
                continue;
            }
            changed.push(claim.id());
        }
        changed.sort();
        changed.dedup();
        if changed.len().saturating_mul(REBUILD_RATIO) > self.claims.len() {
            self.claims = visible(&self.by_id);
        } else {
            for id in &changed {
                sync_visible(&mut self.claims, *id, self.by_id.get(id));
            }
        }
        changed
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

    fn empty_feed() -> FeedSource {
        FeedSource {
            by_id: BTreeMap::new(),
            claims: Vec::new(),
            cursor: VersionVector::default(),
            order: ClaimOrder::default(),
        }
    }

    fn revision(id: u128, seq: u64, tombstone: bool) -> Claim {
        let claim = Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("item"),
        )
        .with_payload(vec![seq as u8]);
        claim.with_tombstone(tombstone)
    }

    // D-050-39: the feed tells buried from silent.
    #[test]
    fn feed_presence_tells_buried_from_silent() {
        let mut feed = empty_feed();
        feed.apply_chunk(&[revision(1, 1, false), revision(2, 2, false)]);
        feed.apply_chunk(&[revision(2, 3, true)]);
        assert!(feed.presence(NodeId::from_raw(1)).is_present());
        assert!(feed.presence(NodeId::from_raw(2)).is_buried());
        assert!(feed.presence(NodeId::from_raw(3)).is_silent());
        assert_eq!(feed.buried().collect::<Vec<_>>(), vec![NodeId::from_raw(2)]);
        assert_eq!(feed.claims.len(), 1);
    }

    // H6: whatever the chunk sizes, the incremental Vec matches a full join.
    #[test]
    fn feed_claims_match_a_full_join_for_any_chunking() {
        let mut all = Vec::new();
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for seq in 1..=3000u64 {
            let id = (next() % 700) as u128;
            all.push(revision(id, seq, next() % 9 == 0));
        }
        for chunk_len in [1usize, 3, 40, 500, 3000] {
            let mut feed = empty_feed();
            for chunk in all.chunks(chunk_len) {
                feed.apply_chunk(chunk);
            }
            assert_eq!(feed.claims, latest(&all), "chunk length {chunk_len}");
        }
    }

    #[test]
    fn a_large_first_chunk_is_not_quadratic() {
        let claims: Vec<_> = (0..200_000u128)
            .map(|id| {
                revision(
                    id.wrapping_mul(0x9e37_79b9_7f4a_7c15) % 1_000_000_007,
                    1,
                    false,
                )
            })
            .collect();
        let started = std::time::Instant::now();
        let mut feed = empty_feed();
        feed.apply_chunk(&claims);
        assert_eq!(feed.claims.len(), 200_000);
        assert!(
            feed.claims
                .windows(2)
                .all(|pair| pair[0].id() < pair[1].id())
        );
        // The quadratic path took minutes here; the rebuild takes well under one.
        assert!(started.elapsed() < std::time::Duration::from_secs(60));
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

    #[test]
    fn apply_chunk_matches_a_cold_visible_rebuild() {
        let mut source = FeedSource {
            by_id: BTreeMap::new(),
            claims: Vec::new(),
            cursor: infinite_db::session::VersionVector::default(),
            order: ClaimOrder::default(),
        };
        let first = item(1, 1);
        let second = item(2, 2);
        source.apply_chunk(&[first.clone(), second.clone()]);
        let revised = item(1, 9).at_revision(RevisionId::legacy(2));
        let changed = source.apply_chunk(std::slice::from_ref(&revised));
        assert_eq!(changed, vec![NodeId::from_raw(1)]);
        let mut join = BTreeMap::new();
        for claim in [&first, &second, &revised] {
            join_claim(&mut join, claim, &ClaimOrder::default());
        }
        assert_eq!(source.claims, visible(&join));
        assert_eq!(
            source
                .claims
                .iter()
                .find(|claim| claim.id() == NodeId::from_raw(2))
                .map(|claim| claim.payload().to_vec()),
            Some(vec![2])
        );

        let tombstone = Claim::new(
            NodeId::from_raw(2),
            RevisionId::legacy(2),
            SpaceId(1),
            Kind::new("item"),
        )
        .with_tombstone(true);
        let gone = source.apply_chunk(std::slice::from_ref(&tombstone));
        assert_eq!(gone, vec![NodeId::from_raw(2)]);
        assert!(
            source
                .claims
                .iter()
                .all(|claim| claim.id() != NodeId::from_raw(2))
        );
        join_claim(&mut join, &tombstone, &ClaimOrder::default());
        assert_eq!(source.claims, visible(&join));
    }

    #[test]
    fn from_cut_claims_keeps_the_cut_without_readmitting() {
        let cut = infinite_db::SealedCut::at_ceiling(RevisionId::legacy(1));
        let claims = vec![item(2, 2), item(1, 1)];
        let admitted = Admitted::from_cut_claims(claims, &cut);
        assert_eq!(admitted.cut(), &cut);
        assert_eq!(
            ids_of(admitted.claims()),
            vec![NodeId::from_raw(1), NodeId::from_raw(2)]
        );
    }

    #[test]
    fn end_scope_source_keeps_links_whose_ends_stay_inside() {
        let (_dir, db) = open();
        let session = db.open_session().unwrap();
        db.assert_claim(&session, item(1, 1)).unwrap();
        db.assert_claim(&session, item(2, 2)).unwrap();
        db.assert_claim(
            &session,
            Claim::new(
                NodeId::from_raw(3),
                RevisionId::ZERO,
                SpaceId(2),
                Kind::new("item"),
            ),
        )
        .unwrap();
        let link = |edge: u128, left: u128, right: u128| {
            Claim::new(
                NodeId::from_raw(edge),
                RevisionId::ZERO,
                SpaceId(9),
                Kind::new("link"),
            )
            .with_endpoints(vec![
                infinite_db::claim::Endpoint::new(
                    infinite_db::kind::Role::new("n"),
                    NodeId::from_raw(left),
                ),
                infinite_db::claim::Endpoint::new(
                    infinite_db::kind::Role::new("n"),
                    NodeId::from_raw(right),
                ),
            ])
        };
        db.assert_claim(&session, link(10, 1, 2)).unwrap();
        db.assert_claim(&session, link(11, 1, 3)).unwrap();
        db.commit(&session).unwrap();
        let cut = db.seal(Duration::from_secs(5)).unwrap();

        let loaded = EndScopeSource {
            cut: cut.clone(),
            node_scopes: vec![SpaceId(1)],
        }
        .load(&db)
        .unwrap();
        assert_eq!(loaded.cut(), &cut);
        assert_eq!(
            ids_of(loaded.claims()),
            vec![
                NodeId::from_raw(1),
                NodeId::from_raw(2),
                NodeId::from_raw(10)
            ]
        );

        let full = CutSource {
            cut: cut.clone(),
            scopes: None,
        }
        .load(&db)
        .unwrap();
        let inside: Vec<NodeId> = full
            .claims()
            .iter()
            .filter(|claim| {
                claim.scope() == SpaceId(1)
                    || (claim.scope() == SpaceId(9)
                        && claim.endpoints().iter().all(|end| {
                            end.node() == NodeId::from_raw(1) || end.node() == NodeId::from_raw(2)
                        }))
            })
            .map(Claim::id)
            .collect();
        assert_eq!(ids_of(loaded.claims()), inside);
    }

    #[test]
    fn end_scope_source_keeps_links_on_links_whatever_the_id_order() {
        let (_dir, db) = open();
        let session = db.open_session().unwrap();
        db.assert_claim(&session, item(1, 1)).unwrap();
        db.assert_claim(&session, item(2, 1)).unwrap();
        let link = |edge: u128, left: u128, right: u128| {
            Claim::new(
                NodeId::from_raw(edge),
                RevisionId::ZERO,
                SpaceId(9),
                Kind::new("link"),
            )
            .with_endpoints(vec![
                infinite_db::claim::Endpoint::new(
                    infinite_db::kind::Role::new("n"),
                    NodeId::from_raw(left),
                ),
                infinite_db::claim::Endpoint::new(
                    infinite_db::kind::Role::new("n"),
                    NodeId::from_raw(right),
                ),
            ])
        };
        // A chain of links on links, each pointing at a link with a larger
        // id: one id-ordered pass would admit only the base link.
        db.assert_claim(&session, link(20, 1, 21)).unwrap();
        db.assert_claim(&session, link(21, 1, 22)).unwrap();
        db.assert_claim(&session, link(22, 1, 2)).unwrap();
        // A link to a node outside the scope stays out, and so does any
        // link that rests on it.
        db.assert_claim(&session, link(23, 1, 99)).unwrap();
        db.assert_claim(&session, link(5, 1, 23)).unwrap();
        db.commit(&session).unwrap();
        let cut = db.seal(Duration::from_secs(5)).unwrap();

        let loaded = EndScopeSource {
            cut,
            node_scopes: vec![SpaceId(1)],
        }
        .load(&db)
        .unwrap();
        assert_eq!(
            ids_of(loaded.claims()),
            [1, 2, 20, 21, 22].map(NodeId::from_raw).to_vec()
        );
    }
}
