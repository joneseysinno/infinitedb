//! Embedded call surface. One method per storage answer, each delegated to the
//! module that owns it. This is not a second engine.

use std::time::Duration;

use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::branch::BranchId;
use crate::branch_overlay::{BranchSession, BranchView};
use crate::claim::Claim;
use crate::collision::IntentCommitOutcome;
use crate::engine_error::EngineError;
use crate::feed::{FeedError, FeedStream};
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::intent::IntentOperationKind;
use crate::kind::{Kind, Polarity};
use crate::merge::{MergeResult, MergeStrategy};
use crate::open::OpenOptions;
use crate::presence::Presence;
use crate::provenance::FrameId;
use crate::sealed_cut::{ReadView, SealedCut};
use crate::session::{VersionVector, WriteSession};
use crate::write::{Database, ReadTxn};

/// The embedded database. Writes go through a [`WriteSession`]. Monotone reads
/// take a [`ReadView`]. Presence and frame resolution take a [`SealedCut`].
pub struct InfiniteDb {
    inner: Database,
}

impl InfiniteDb {
    pub fn open(path: impl AsRef<std::path::Path>) -> Result<Self, EngineError> {
        Ok(Self {
            inner: Database::open(path)?,
        })
    }

    pub fn open_with(
        path: impl AsRef<std::path::Path>,
        options: OpenOptions,
    ) -> Result<Self, EngineError> {
        Ok(Self {
            inner: Database::open_with(path, options)?,
        })
    }

    pub fn inner(&self) -> &Database {
        &self.inner
    }

    pub fn open_session(&self) -> Result<WriteSession, EngineError> {
        self.inner.open_session()
    }

    pub fn assert_claim(
        &self,
        session: &WriteSession,
        claim: Claim,
    ) -> Result<RevisionId, EngineError> {
        self.inner.assert_claim(session, claim)
    }

    /// Queue `claims`, all with one time. If another writer gives some of the
    /// same ids new values at the same moment, the latest of all of them is
    /// one writer's, not some of each (D-050-100). Claims queued by separate
    /// calls have separate times.
    ///
    /// If one claim is refused, those before it stay queued:
    /// [`WriteSession::discard`] drops them.
    pub fn assert_claims(
        &self,
        session: &WriteSession,
        claims: Vec<Claim>,
    ) -> Result<Vec<RevisionId>, EngineError> {
        let mut revisions = Vec::with_capacity(claims.len());
        for claim in claims {
            let revision = if revisions.is_empty() {
                session.stamp()?
            } else {
                session.stamp_again()?
            };
            self.inner.append_stamped(
                session,
                claim.at_revision(revision),
                IntentOperationKind::Insert,
            )?;
            revisions.push(revision);
        }
        Ok(revisions)
    }

    pub fn tombstone(
        &self,
        session: &WriteSession,
        id: NodeId,
        scope: SpaceId,
        kind: Kind,
    ) -> Result<RevisionId, EngineError> {
        self.inner.assert_claim(
            session,
            Claim::new(id, RevisionId::ZERO, scope, kind).with_tombstone(true),
        )
    }

    /// Bury `id` with a headstone that says why (D-050-40). `buries` names
    /// the revision being buried, when the caller knows it. History is kept.
    pub fn bury(
        &self,
        session: &WriteSession,
        id: NodeId,
        scope: SpaceId,
        kind: Kind,
        reason: crate::claim::BurialReason,
        buries: Option<crate::ids::RevisionId>,
    ) -> Result<RevisionId, EngineError> {
        self.inner.assert_claim(
            session,
            Claim::new(id, RevisionId::ZERO, scope, kind).with_burial(reason, buries),
        )
    }

    /// Restore a buried claim: `claim` is the restored content, written as a
    /// new revision that names the buried revision it restores and why.
    pub fn exhume(
        &self,
        session: &WriteSession,
        claim: Claim,
        restores: crate::ids::RevisionId,
        reason: impl Into<String>,
    ) -> Result<RevisionId, EngineError> {
        self.inner.assert_claim(
            session,
            claim
                .with_tombstone(false)
                .with_headstone(None)
                .with_exhumation(Some(crate::claim::Exhumation {
                    restores,
                    reason: reason.into(),
                })),
        )
    }

    /// Sync the session WAL once and publish the pending group.
    ///
    /// On the embedded profile the WAL is the durability boundary. Shard logs
    /// and `commits.bin` are fsynced at a checkpoint. Drop of the database
    /// checkpoints, then finished session files can be deleted.
    pub fn commit(&self, session: &WriteSession) -> Result<IntentCommitOutcome, EngineError> {
        self.inner.commit(session)
    }

    /// [`Self::commit`] with a note of who and why. See
    /// [`Database::commit_with`].
    pub fn commit_with(
        &self,
        session: &WriteSession,
        note: &crate::commit_note::CommitNote,
    ) -> Result<(IntentCommitOutcome, NodeId), EngineError> {
        self.inner.commit_with(session, note)
    }

    /// The note of the commit that published `revision`.
    pub fn commit_note(
        &self,
        session: crate::hlc::SessionId,
        revision: RevisionId,
    ) -> Result<Option<crate::commit_note::StoredNote>, EngineError> {
        self.inner.commit_note(session, revision)
    }

    /// Notes of the commits that name `cause` as their cause.
    pub fn commits_caused_by(
        &self,
        cause: NodeId,
    ) -> Result<Vec<crate::commit_note::StoredNote>, EngineError> {
        self.inner.commits_caused_by(cause)
    }

    /// Copy this open database to `to`. See [`Database::backup`].
    pub fn backup(
        &self,
        to: impl AsRef<std::path::Path>,
    ) -> Result<crate::BackupReport, EngineError> {
        self.inner.backup(to)
    }

    /// Last checkpoint or post-publish commit-log failure, if any.
    pub fn checkpoint_health(&self) -> Option<String> {
        self.inner.checkpoint_health()
    }

    /// Every stored revision of `id` visible in `view`, revision order.
    /// [`Self::history`] is the revisions since the last tombstone.
    pub fn fetch(&self, id: NodeId, view: ReadView<'_>) -> Vec<Claim> {
        self.inner.revisions_in(id, view)
    }

    /// Every shard's live view as one picture.
    ///
    /// Reads through the returned [`crate::LiveView`] see each committed
    /// intent entirely or not at all, across shards, and keep that picture
    /// while it is held. Two separate `fetch_latest` calls are two pictures.
    pub fn live_view(&self) -> crate::LiveView {
        self.inner.live_view()
    }

    /// Latest live revision of `id` admitted by `view`.
    ///
    /// `None` merges two states: the id is silent (never written) or buried
    /// (its latest revision is a tombstone). Use [`Self::presence_in`] to
    /// tell them apart (D-050-39).
    pub fn fetch_latest(&self, id: NodeId, view: ReadView<'_>) -> Option<Claim> {
        self.inner.fetch_latest(id, view)
    }

    /// Allotted, used and void bytes (D-050-44).
    pub fn space(&self) -> Result<crate::SpaceReport, EngineError> {
        self.inner.space()
    }

    /// Silent, buried or present for `id` under `view`, live or sealed.
    pub fn presence_in(&self, id: NodeId, view: ReadView<'_>) -> Presence {
        self.inner.presence_in(id, view)
    }

    /// How many revisions of `id` `view` admits.
    ///
    /// `since_tombstone` counts only the revisions after the last delete.
    pub fn revision_count(&self, id: NodeId, view: ReadView<'_>, since_tombstone: bool) -> u64 {
        self.inner.revision_count(id, view, since_tombstone)
    }

    /// Revisions of `id` since the last tombstone, oldest first.
    pub fn history(&self, id: NodeId, view: ReadView<'_>) -> Vec<Claim> {
        self.inner.history(id, view)
    }

    /// [`Self::history`] newest first, reading each claim when asked for.
    pub fn history_rev(
        &self,
        id: NodeId,
        view: ReadView<'_>,
    ) -> impl Iterator<Item = Claim> + use<> {
        self.inner.history_rev(id, view)
    }

    /// The latest revision of `id` that carried `tag` = `value`. See
    /// [`Database::revision_where`].
    pub fn revision_where(
        &self,
        id: NodeId,
        tag: crate::tags::TagId,
        value: u64,
        view: ReadView<'_>,
    ) -> Option<Claim> {
        self.inner.revision_where(id, tag, value, view)
    }

    /// Live ids in `scope`. Latest revision wins; a tombstone means absent.
    pub fn live_ids(&self, scope: SpaceId, kind: Option<&Kind>, view: ReadView<'_>) -> Vec<NodeId> {
        self.inner.live_ids(scope, kind, view)
    }

    /// Live ids whose latest revision carries `(tag, value)`.
    pub fn find_by_tag(
        &self,
        scope: SpaceId,
        kind: Option<&Kind>,
        tag: crate::tags::TagId,
        value: u64,
        view: ReadView<'_>,
    ) -> Vec<NodeId> {
        self.inner.find_by_tag(scope, kind, tag, value, view)
    }

    /// The version-vector cut of the commit that published `revision`.
    pub fn cut_for_revision(
        &self,
        session: crate::hlc::SessionId,
        revision: RevisionId,
    ) -> Result<SealedCut, EngineError> {
        self.inner.cut_for_revision(session, revision)
    }

    /// The last commit that changed `scope`. An equal value later means
    /// nothing in the scope has changed. See [`Database::last_commit`].
    pub fn last_commit(&self, scope: SpaceId) -> Option<crate::ScopeCommit> {
        self.inner.last_commit(scope)
    }

    /// Wait until derivation has applied every published batch.
    pub fn wait_indexes(&self) -> Result<(), EngineError> {
        self.inner.wait_indexes()
    }

    /// Claims of `kind` admitted by `frame` at `cut`. Id order.
    pub fn iterate_kind(
        &self,
        frame: FrameId,
        scope: SpaceId,
        kind: &Kind,
        cut: &SealedCut,
    ) -> Result<Vec<Claim>, EngineError> {
        let mut claims: Vec<Claim> = self
            .inner
            .query_frame(frame, scope, cut)?
            .into_iter()
            .filter(|resolved| !resolved.suppressed && resolved.claim.kind() == kind)
            .map(|resolved| resolved.claim)
            .collect();
        claims.sort_by_key(Claim::id);
        Ok(claims)
    }

    /// Claims that name `node`, id-sorted. A live view waits until indexes
    /// have applied every batch already published to shards. A sealed view
    /// waits until derivation has applied that cut, then reads the same
    /// index. It is not rebuilt by scanning the admitted claims.
    ///
    /// Only kinds the reverse-index policy covers have rows (D-050-46).
    /// With `kind: None` the others are left out; naming one of them fails
    /// with [`EngineError::KindNotIndexed`].
    pub fn incident(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        kind: Option<&Kind>,
        view: ReadView<'_>,
    ) -> Result<Vec<(NodeId, Polarity)>, EngineError> {
        if let Some(kind) = kind {
            if !self.inner.reverse_indexed(kind) {
                return Err(EngineError::KindNotIndexed {
                    kind: kind.as_str().to_string(),
                });
            }
        }
        let mut rows = match view {
            ReadView::Live => self.inner.incident(node, polarity, kind),
            ReadView::Sealed(cut) => self.inner.incident_sealed(node, polarity, kind, cut)?,
            ReadView::Branch(branch) => self.inner.incident_on(node, polarity, kind, branch)?,
        };
        rows.sort_by_key(|(id, _)| *id);
        Ok(rows)
    }

    pub fn chart_cell(
        &self,
        container: NodeId,
        cell: &VectorKey,
        view: ReadView<'_>,
    ) -> Result<Vec<NodeId>, EngineError> {
        Ok(match view {
            ReadView::Live => self.inner.chart_cell(container, cell),
            ReadView::Sealed(cut) => self.inner.chart_cell_sealed(container, cell, cut)?,
            ReadView::Branch(branch) => self.inner.chart_cell_on(container, cell, branch)?,
        })
    }

    pub fn chart_box(
        &self,
        container: NodeId,
        region: &BoxQuery,
        view: ReadView<'_>,
    ) -> Result<Vec<NodeId>, EngineError> {
        Ok(match view {
            ReadView::Live => self.inner.chart_box(container, region),
            ReadView::Sealed(cut) => self.inner.chart_box_sealed(container, region, cut)?,
            ReadView::Branch(branch) => self.inner.chart_box_on(container, region, branch)?,
        })
    }

    pub fn presence(&self, id: NodeId, cut: &SealedCut) -> Result<Presence, EngineError> {
        self.inner.presence(id, cut)
    }

    pub fn read(&self) -> ReadTxn<'_> {
        self.inner.read()
    }

    pub fn seal(&self, deadline: Duration) -> Result<SealedCut, EngineError> {
        self.read().seal(deadline)
    }

    pub fn subscribe(&self, cursor: &VersionVector) -> Result<FeedStream, FeedError> {
        self.inner.subscribe(cursor)
    }

    /// A stream of only what `filter` passes. See
    /// [`Database::subscribe_where`].
    pub fn subscribe_where(
        &self,
        cursor: &VersionVector,
        filter: crate::feed::FeedFilter,
    ) -> Result<FeedStream, FeedError> {
        self.inner.subscribe_where(cursor, filter)
    }

    pub fn bootstrap(&self, cut: &SealedCut) -> Result<(Vec<Claim>, FeedStream), FeedError> {
        self.inner.bootstrap(cut)
    }

    pub fn fork_branch(
        &self,
        name: &str,
        scopes: std::collections::BTreeSet<SpaceId>,
    ) -> Result<BranchId, EngineError> {
        self.inner.fork_branch(name, scopes)
    }

    /// Every branch, main first.
    pub fn branches(&self) -> Vec<crate::branch::Branch> {
        self.inner.branches()
    }

    /// `branch` as it is now. Read it with [`ReadView::Branch`].
    pub fn branch_view(&self, branch: BranchId) -> Result<BranchView, EngineError> {
        self.inner.branch_view(branch)
    }

    /// Open a writer on `branch`.
    pub fn open_branch_session(&self, branch: BranchId) -> Result<BranchSession<'_>, EngineError> {
        self.inner.open_branch_session(branch)
    }

    /// Forget `branch` and what was written on it. Main is not touched.
    pub fn drop_branch(&self, branch: BranchId) -> Result<(), EngineError> {
        self.inner.drop_branch(branch)
    }

    /// Bring what `branch` wrote into main. See [`Database::merge_branch`].
    pub fn merge_branch(
        &self,
        branch: BranchId,
        strategy: MergeStrategy,
    ) -> Result<MergeResult, EngineError> {
        self.inner.merge_branch(branch, strategy)
    }
}
