//! Authenticated connection state. This is not a write session: the writer is
//! opened on the first assert and dropped on commit.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use crate::branch::BranchId;
use crate::hlc::SessionId as WriteSessionId;
use crate::ids::{RevisionId, SpaceId};
use crate::lock_audit::unwrap_lock;
use crate::sealed_cut::SealedCut;
use crate::session::WriteSession;

use super::queued::Queued;
use super::runtime::DEFAULT_UNCOMMITTED_BYTES;

/// Cuts one connection can hold. The oldest is let go for a new one, and its
/// token is then `InvalidCut`: a cut keeps the ledger as it was in memory
/// (D-050-99).
pub const MAX_CUTS: usize = 64;

/// Opaque connection token. Sixteen random bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnectionId(pub [u8; 16]);

impl ConnectionId {
    pub fn new_random() -> Self {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).expect("operating system random source");
        Self(bytes)
    }

    pub fn as_hex(&self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

/// What a token may do in a scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessLevel {
    ReadOnly,
    ReadWrite,
    /// Also write what counts for the whole database: index recipes
    /// (D-050-99).
    Admin,
}

#[derive(Debug, Clone)]
pub struct SpaceGrant {
    pub space: SpaceId,
    pub level: AccessLevel,
}

/// Who a request is for when requests take turns (D-050-81).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Tenant {
    /// Everyone whose token opens the same spaces: one company, however many
    /// tokens and connections it has.
    Spaces(Arc<[SpaceId]>),
    /// Without tokens every connection has the same grants, so each is its
    /// own.
    Connection(ConnectionId),
}

/// One TCP connection: grants, the branch it opened on, and the cut tokens it
/// has been handed. Tokens are not valid on any other connection.
pub struct Session {
    pub id: ConnectionId,
    pub branch: BranchId,
    pub pinned_snapshot: u64,
    pub opened_at: RevisionId,
    grants: Vec<SpaceGrant>,
    tenant: Tenant,
    cuts: Mutex<VecDeque<(u128, SealedCut)>>,
    // Before `queued`: what was queued is gone when its ids are let go.
    writer: Mutex<Option<WriteSession>>,
    queued: Mutex<Queued>,
    max_uncommitted_bytes: usize,
}

impl Session {
    pub fn open_at_revision(
        branch: BranchId,
        pinned_snapshot: u64,
        opened_at: RevisionId,
        grants: Vec<SpaceGrant>,
    ) -> Self {
        let id = ConnectionId::new_random();
        Self {
            id,
            tenant: Tenant::Connection(id),
            branch,
            pinned_snapshot,
            opened_at,
            grants,
            cuts: Mutex::default(),
            writer: Mutex::new(None),
            queued: Mutex::default(),
            max_uncommitted_bytes: DEFAULT_UNCOMMITTED_BYTES,
        }
    }

    pub(crate) fn with_max_uncommitted_bytes(mut self, bytes: usize) -> Self {
        self.max_uncommitted_bytes = bytes;
        self
    }

    pub(crate) fn max_uncommitted_bytes(&self) -> usize {
        self.max_uncommitted_bytes
    }

    pub(crate) fn queued(&self) -> std::sync::MutexGuard<'_, Queued> {
        unwrap_lock(&self.queued)
    }

    /// Take turns with every connection granted the same spaces.
    pub(crate) fn shared_by_grants(mut self) -> Self {
        let mut spaces: Vec<SpaceId> = self.readable_scopes().collect();
        spaces.sort_unstable();
        spaces.dedup();
        self.tenant = Tenant::Spaces(spaces.into());
        self
    }

    pub(crate) fn tenant(&self) -> &Tenant {
        &self.tenant
    }

    pub fn access(&self, space: SpaceId) -> Option<AccessLevel> {
        self.grants
            .iter()
            .find(|grant| grant.space == space)
            .map(|grant| grant.level)
    }

    /// Any grant for a scope lets the connection read it.
    pub fn can_read(&self, space: SpaceId) -> bool {
        self.access(space).is_some()
    }

    pub fn readable_scopes(&self) -> impl Iterator<Item = SpaceId> + '_ {
        self.grants.iter().map(|grant| grant.space)
    }

    pub fn can_write(&self, space: SpaceId) -> bool {
        matches!(
            self.access(space),
            Some(AccessLevel::ReadWrite) | Some(AccessLevel::Admin)
        )
    }

    pub fn is_admin(&self, space: SpaceId) -> bool {
        self.access(space) == Some(AccessLevel::Admin)
    }

    pub fn can_manage_branches(&self) -> bool {
        self.grants
            .iter()
            .any(|grant| matches!(grant.level, AccessLevel::ReadWrite | AccessLevel::Admin))
    }

    pub fn writer_session_id(&self) -> Option<WriteSessionId> {
        unwrap_lock(&self.writer).as_ref().map(WriteSession::id)
    }

    pub(crate) fn writer(&self) -> std::sync::MutexGuard<'_, Option<WriteSession>> {
        unwrap_lock(&self.writer)
    }

    /// Store `cut` and return a nonzero token. The token is meaningless outside
    /// this session.
    pub fn issue_cut(&self, cut: SealedCut) -> u128 {
        let mut token = random_token();
        let mut cuts = unwrap_lock(&self.cuts);
        while token == 0 || cuts.iter().any(|(known, _)| *known == token) {
            token = random_token();
        }
        if cuts.len() == MAX_CUTS {
            cuts.pop_front();
        }
        cuts.push_back((token, cut));
        token
    }

    pub fn cut(&self, token: u128) -> Option<SealedCut> {
        unwrap_lock(&self.cuts)
            .iter()
            .find(|(known, _)| *known == token)
            .map(|(_, cut)| cut.clone())
    }
}

fn random_token() -> u128 {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("operating system random source");
    u128::from_le_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session(level: AccessLevel) -> Session {
        Session::open_at_revision(
            BranchId::MAIN,
            0,
            RevisionId::ZERO,
            vec![SpaceGrant {
                space: SpaceId(1),
                level,
            }],
        )
    }

    #[test]
    fn read_only_cannot_write() {
        assert!(!session(AccessLevel::ReadOnly).can_write(SpaceId(1)));
    }

    #[test]
    fn read_write_can_write_its_grant_only() {
        let session = session(AccessLevel::ReadWrite);
        assert!(session.can_write(SpaceId(1)));
        assert!(session.access(SpaceId(99)).is_none());
    }
}
