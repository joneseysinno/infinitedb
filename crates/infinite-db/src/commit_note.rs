//! Who made a commit, why, and because of which earlier one (D-050-68, SES
//! feedback F-20).
//!
//! A note is a claim, `idb:commit_note` in [`NOTE_SCOPE`], written last in
//! the commit it is about. So it is durable, atomic and exported with the
//! claims beside it, and the feed delivers it with them. Its bytes are the
//! writer's own; the engine never reads them. A cause is an endpoint
//! naming the note of the commit that led to this one, so "what did this
//! commit lead to" is an incidence read.

use crate::claim::{Claim, Endpoint};
use crate::collision::IntentCommitOutcome;
use crate::engine_error::EngineError;
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{Role, SystemKind};
use crate::replica::ReplicaId;
use crate::sealed_cut::ReadView;
use crate::session::WriteSession;
use crate::validate::ValidateError;
use crate::write::Database;

/// The scope every commit note lives in.
pub const NOTE_SCOPE: SpaceId = SpaceId(u64::MAX - 1);
/// The most bytes a note may hold.
pub const MAX_NOTE_BYTES: usize = 1024;
/// The role of the endpoint that names the causing commit's note.
pub const ROLE_CAUSE: &str = "cause";

/// What a writer says about a commit.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CommitNote {
    /// Opaque, at most [`MAX_NOTE_BYTES`].
    pub payload: Vec<u8>,
    /// The note of the commit this one answers or follows from.
    pub cause: Option<NodeId>,
}

impl CommitNote {
    pub fn new(payload: impl Into<Vec<u8>>) -> Self {
        Self {
            payload: payload.into(),
            cause: None,
        }
    }

    pub fn because_of(mut self, cause: NodeId) -> Self {
        self.cause = Some(cause);
        self
    }

    fn claim(&self, id: NodeId) -> Claim {
        let ends = self
            .cause
            .map(|cause| Endpoint::new(Role::new(ROLE_CAUSE), cause));
        Claim::new(
            id,
            RevisionId::ZERO,
            NOTE_SCOPE,
            SystemKind::CommitNote.kind(),
        )
        .with_endpoints(ends.into_iter().collect())
        .with_payload(self.payload.clone())
    }
}

/// A note as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredNote {
    /// Names the commit: pass it to [`CommitNote::because_of`].
    pub id: NodeId,
    pub session: SessionId,
    /// The commit's last revision.
    pub revision: RevisionId,
    pub note: CommitNote,
}

impl StoredNote {
    /// The note `claim` is, if it is one. For readers of the feed and of
    /// imported claims.
    pub fn from_claim(claim: &Claim) -> Option<Self> {
        if claim.tombstone() || claim.kind().as_str() != SystemKind::CommitNote.prefixed() {
            return None;
        }
        Some(Self {
            id: claim.id(),
            session: claim.session(),
            revision: claim.revision(),
            note: CommitNote {
                payload: claim.payload().to_vec(),
                cause: claim.endpoints().first().map(Endpoint::node),
            },
        })
    }

    /// When the commit was written, in Unix milliseconds.
    pub fn at_ms(&self) -> u64 {
        self.revision.stamp().physical_ms
    }
}

pub(crate) fn validate(claim: &Claim) -> Result<(), ValidateError> {
    let malformed = |why| Err(ValidateError::CommitNoteMalformed(why));
    if claim.scope() != NOTE_SCOPE {
        return malformed("it belongs in NOTE_SCOPE");
    }
    if claim.payload().len() > MAX_NOTE_BYTES {
        return malformed("it is over MAX_NOTE_BYTES");
    }
    match claim.endpoints() {
        [] => Ok(()),
        [end] if end.role().as_str() == ROLE_CAUSE => Ok(()),
        _ => malformed("its one endpoint may only be a cause"),
    }
}

/// A commit's note is found from its session and first revision, without an
/// index. The replica id keeps two ledgers' notes apart once one imports
/// the other. A retried commit comes out as the same note.
fn note_id(replica: ReplicaId, session: SessionId, first: RevisionId) -> NodeId {
    let mut hash = blake3::Hasher::new_derive_key("infinite-db 2026 commit note id");
    hash.update(&replica.0.to_le_bytes());
    hash.update(&session.0.to_le_bytes());
    hash.update(&first.stamp().pack().to_le_bytes());
    let bytes = hash.finalize();
    NodeId::from_raw(u128::from_le_bytes(
        bytes.as_bytes()[..16].try_into().expect("16 bytes"),
    ))
}

impl Database {
    /// [`Self::commit`], with a note about the commit written in it.
    /// Returns the note's id beside the outcome, for later commits to name
    /// as their cause.
    ///
    /// The session must have claims pending: a note is about a change. If
    /// the commit fails without being committed, call this again to retry.
    pub fn commit_with(
        &self,
        session: &WriteSession,
        note: &CommitNote,
    ) -> Result<(IntentCommitOutcome, NodeId), EngineError> {
        let pending = session.peek_checkpoint().map_err(EngineError::Intent)?;
        let id = note_id(self.replica_id()?, session.id(), pending.first_revision);
        self.assert_claim(session, note.claim(id))?;
        Ok((self.commit(session)?, id))
    }

    /// The note of the commit that published `revision`, or `None` if it
    /// had none. Commits of another replica are not found this way: their
    /// notes arrive with their claims (see [`StoredNote::from_claim`]).
    pub fn commit_note(
        &self,
        session: SessionId,
        revision: RevisionId,
    ) -> Result<Option<StoredNote>, EngineError> {
        let record = self
            .commits
            .find(session, revision)
            .ok_or(EngineError::CommitNotRecorded { session, revision })?;
        Ok(self.note(note_id(self.replica_id()?, session, record.first)))
    }

    /// The note stored under `id`.
    pub fn note(&self, id: NodeId) -> Option<StoredNote> {
        StoredNote::from_claim(&self.fetch_latest(id, ReadView::Live)?)
    }

    /// Notes of the commits that name `cause` as their cause, oldest first.
    ///
    /// Reads the reverse index, so a policy that leaves out
    /// `idb:commit_note` makes this [`EngineError::KindNotIndexed`].
    pub fn commits_caused_by(&self, cause: NodeId) -> Result<Vec<StoredNote>, EngineError> {
        let kind = SystemKind::CommitNote.kind();
        if !self.reverse_indexed(&kind) {
            return Err(EngineError::KindNotIndexed {
                kind: kind.as_str().to_string(),
            });
        }
        let mut notes: Vec<StoredNote> = self
            .incident(cause, None, Some(&kind))
            .into_iter()
            .filter_map(|(id, _)| self.note(id))
            .collect();
        notes.sort_by(|a, b| {
            let newer = self.claim_order.compare(a.revision, b.revision);
            newer.then_with(|| a.id.cmp(&b.id))
        });
        Ok(notes)
    }
}
