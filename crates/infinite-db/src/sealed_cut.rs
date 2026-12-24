//! A sealed cut is a version vector whose components are at or below each
//! session's committed frontier, or an explicit as-of ceiling.
//!
//! Non-monotone reads take `&SealedCut`. The constructor is crate-private;
//! callers get one from [`crate::write::ReadTxn::cut`],
//! [`crate::write::ReadTxn::seal`] or [`SealedCut::at_ceiling`].

use std::thread;
use std::time::{Duration, Instant};

use crate::branch_overlay::BranchView;
use crate::claim::Claim;
use crate::engine_error::EngineError;
use crate::hlc::SessionId;
use crate::ids::{RevisionId, SpaceId};
use crate::session::VersionVector;
use crate::write::Database;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedCut {
    vector: VersionVector,
    ceiling: Option<RevisionId>,
}

/// `Live` sees whatever is admitted now. `Sealed` repeats, and so does
/// `Branch`: a cut of main with a branch's claims on top (D-050-71).
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub enum ReadView<'a> {
    Live,
    Sealed(&'a SealedCut),
    Branch(&'a BranchView),
}

impl SealedCut {
    /// An explicit as-of ceiling. Every session is visible through this revision.
    pub fn at_ceiling(ceiling: RevisionId) -> Self {
        Self {
            vector: VersionVector::default(),
            ceiling: Some(ceiling),
        }
    }

    /// A cut pinned to one commit's version vector.
    pub fn from_vector(vector: VersionVector) -> Self {
        Self {
            vector,
            ceiling: None,
        }
    }

    pub fn vector(&self) -> &VersionVector {
        &self.vector
    }

    pub fn admits(&self, claim: &Claim) -> bool {
        self.admits_revision(claim.session(), claim.revision())
    }

    /// Same rule as [`Self::admits`], for an index row that already stores
    /// the session and revision.
    pub fn admits_revision(&self, session: crate::hlc::SessionId, revision: RevisionId) -> bool {
        if let Some(ceiling) = self.ceiling {
            return revision <= ceiling;
        }
        self.vector
            .get(session)
            .is_some_and(|ceiling| revision <= ceiling)
    }
}

impl ReadView<'_> {
    pub fn admits(self, claim: &Claim, live: impl Fn(&Claim) -> bool) -> bool {
        match self {
            ReadView::Live => live(claim),
            ReadView::Sealed(cut) => cut.admits(claim),
            ReadView::Branch(branch) => branch.admits(claim),
        }
    }
}

/// Wait until every component of `wanted` is at or below that session's
/// committed frontier, and the indexes cover it.
///
/// This does not checkpoint: what a cut covers is durable through the
/// session logs, or within the durability window (D-050-64).
pub fn seal_vector(
    db: &Database,
    wanted: &VersionVector,
    deadline: Duration,
) -> Result<SealedCut, EngineError> {
    let started = Instant::now();
    loop {
        let lagging = lagging_sessions(db, wanted);
        if lagging.is_empty() {
            let remaining = deadline.saturating_sub(started.elapsed());
            db.indexes.wait_caught_up_for(remaining)?;
            return Ok(SealedCut {
                vector: wanted.clone(),
                ceiling: None,
            });
        }
        if started.elapsed() >= deadline {
            return Err(EngineError::CutNotSealed { lagging });
        }
        thread::sleep(Duration::from_millis(1));
    }
}

fn lagging_sessions(db: &Database, wanted: &VersionVector) -> Vec<SessionId> {
    let mut lagging = Vec::new();
    for (session, revision) in wanted.iter() {
        if db.stable_for_session(*session) < *revision {
            lagging.push(*session);
        }
    }
    lagging
}

impl Database {
    /// Latest live revision of each id admitted by `cut`. Tombstones stay hidden.
    ///
    /// Works from revision rows, then reads the chosen claims a block at a
    /// time, so it decodes each sealed block once (D-050-51).
    pub fn query_cut(&self, cut: &SealedCut) -> Vec<Claim> {
        let mut claims = Vec::new();
        for view in self.shard_views() {
            let mut keys = Vec::new();
            // Every id the shard holds, whatever scope sets it indexes
            // (D-050-57): its admitted latest revision names its scope.
            for id in view.revisions.keys() {
                let Some(meta) =
                    crate::shard_view::latest_admitted_meta(&view, *id, |session, revision| {
                        cut.admits_revision(session, revision)
                    })
                else {
                    continue;
                };
                if !meta.tombstone() {
                    keys.push((*id, meta.revision()));
                }
            }
            claims.extend(crate::shard_view::claims_at(&view, &keys));
        }
        claims.sort_by_key(|claim| (claim.scope().0, claim.id(), claim.revision()));
        claims
    }

    /// Every non-tombstone revision admitted by `cut`.
    pub fn query_cut_revisions(&self, cut: &SealedCut) -> Vec<Claim> {
        let mut claims = self.export_claims();
        claims.retain(|claim| !claim.tombstone() && cut.admits(claim));
        claims.sort_by_key(|claim| (claim.scope().0, claim.id(), claim.revision()));
        claims
    }

    pub fn query_cut_scope(&self, cut: &SealedCut, scope: SpaceId) -> Vec<Claim> {
        let mut claims = Vec::new();
        for id in self.live_ids(scope, None, crate::sealed_cut::ReadView::Sealed(cut)) {
            if let Some(claim) = self.fetch_latest(id, crate::sealed_cut::ReadView::Sealed(cut)) {
                claims.push(claim);
            }
        }
        claims.sort_by_key(|claim| (claim.id(), claim.revision()));
        claims
    }
}
