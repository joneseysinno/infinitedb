//! Embedded call surface. One method per storage answer, each delegated to the
//! module that owns it. This is not a second engine.

use std::time::Duration;

use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::branch::BranchId;
use crate::claim::Claim;
use crate::collision::IntentCommitOutcome;
use crate::engine_error::EngineError;
use crate::feed::{FeedError, FeedStream};
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::index::chart::ChartIndex;
use crate::index::incidence::IncidenceIndex;
use crate::kind::{Kind, Polarity};
use crate::merge::{MergeResult, MergeStrategy};
use crate::open::OpenOptions;
use crate::provenance::FrameId;
use crate::sealed_cut::{ReadView, SealedCut};
use crate::session::{VersionVector, WriteSession};
use crate::void::Presence;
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

    pub fn assert_claims(
        &self,
        session: &WriteSession,
        claims: Vec<Claim>,
    ) -> Result<Vec<RevisionId>, EngineError> {
        let mut revisions = Vec::with_capacity(claims.len());
        for claim in claims {
            revisions.push(self.inner.assert_claim(session, claim)?);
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

    /// Sync the session WAL and publish the pending group.
    pub fn commit(&self, session: &WriteSession) -> Result<IntentCommitOutcome, EngineError> {
        let durable = self.inner.sync_session_wal(session)?;
        self.inner.commit_session_intent(session, &durable)
    }

    /// Every stored revision of `id` visible in `view`, revision order.
    pub fn fetch(&self, id: NodeId, view: ReadView<'_>) -> Vec<Claim> {
        self.inner
            .claims_for(id)
            .into_iter()
            .filter(|claim| view.admits(claim, |_| true))
            .collect()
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

    /// Claims that name `node`, id-sorted. A sealed view is rebuilt from the
    /// claims that cut admits, not from the live index.
    pub fn incident(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        view: ReadView<'_>,
    ) -> Vec<(NodeId, Polarity)> {
        let mut rows = match view {
            ReadView::Live => self.inner.incident(node, polarity),
            ReadView::Sealed(cut) => {
                let claims = self.admitted(cut);
                IncidenceIndex::from_claims(&claims)
                    .incident(node, polarity)
                    .into_iter()
                    .map(|row| (row.claim, row.polarity))
                    .collect()
            }
        };
        rows.sort_by_key(|(id, _)| *id);
        rows
    }

    pub fn chart_cell(
        &self,
        container: NodeId,
        cell: &VectorKey,
        view: ReadView<'_>,
    ) -> Vec<NodeId> {
        match view {
            ReadView::Live => self.inner.chart_cell(container, cell),
            ReadView::Sealed(cut) => ChartIndex::from_claims(&self.admitted(cut))
                .cell_candidates(container, cell)
                .into_iter()
                .map(|hit| hit.claim)
                .collect(),
        }
    }

    pub fn chart_box(
        &self,
        container: NodeId,
        region: &BoxQuery,
        view: ReadView<'_>,
    ) -> Vec<NodeId> {
        match view {
            ReadView::Live => self.inner.chart_box(container, region),
            ReadView::Sealed(cut) => ChartIndex::from_claims(&self.admitted(cut))
                .box_candidates(container, region)
                .into_iter()
                .map(|hit| hit.claim)
                .collect(),
        }
    }

    pub fn presence(&self, id: NodeId, cut: &SealedCut) -> Presence {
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

    pub fn merge_branch(
        &self,
        branch: BranchId,
        strategy: MergeStrategy,
    ) -> Result<MergeResult, EngineError> {
        self.inner.merge_branch(branch, strategy)
    }

    fn admitted(&self, cut: &SealedCut) -> Vec<Claim> {
        self.inner
            .export_claims()
            .into_iter()
            .filter(|claim| cut.admits(claim))
            .collect()
    }
}
