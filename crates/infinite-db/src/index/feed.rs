//! Feed index: claims ordered by `(session, revision)`.
//!
//! Session logs are truncated once a commit is applied, so a resume cannot
//! replay retained log segments. The ordered index is the shape that still
//! answers "claims after this version vector".

use std::collections::BTreeMap;
use std::ops::Bound;

use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::ids::RevisionId;
use crate::session::VersionVector;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedEntry {
    pub session: SessionId,
    pub revision: RevisionId,
    pub claim: Claim,
}

#[derive(Debug, Clone, Default)]
pub struct FeedIndex {
    /// Per session, revisions in order. A following read ranges one session
    /// instead of scanning every retained claim.
    by_session: BTreeMap<u32, BTreeMap<RevisionId, FeedEntry>>,
    floor: BTreeMap<u32, RevisionId>,
}

impl FeedIndex {
    pub fn from_claims(claims: &[Claim]) -> Self {
        let mut index = Self::default();
        for claim in claims {
            index.admit_one(claim);
        }
        index
    }

    pub fn admit_one(&mut self, claim: &Claim) {
        let entry = FeedEntry {
            session: claim.session(),
            revision: claim.revision(),
            claim: claim.clone(),
        };
        self.by_session
            .entry(entry.session.0)
            .or_default()
            .insert(entry.revision, entry);
    }

    pub fn set_floor(&mut self, floor: &VersionVector) {
        self.floor = floor
            .0
            .iter()
            .map(|(session, rev)| (session.0, *rev))
            .collect();
        self.by_session.retain(|session, revisions| {
            if let Some(floor) = self.floor.get(session) {
                revisions.retain(|revision, _| revision > floor);
            }
            !revisions.is_empty()
        });
    }

    pub fn floor_vector(&self) -> VersionVector {
        VersionVector(
            self.floor
                .iter()
                .map(|(&session, revision)| (SessionId(session), *revision))
                .collect(),
        )
    }

    /// `Err` when `cursor` is older than the retention floor. No partial list.
    pub fn after(&self, cursor: &VersionVector) -> Result<Vec<Claim>, VersionVector> {
        for (session, revision) in &cursor.0 {
            if let Some(floor) = self.floor.get(&session.0)
                && revision < floor
            {
                return Err(self.floor_vector());
            }
        }
        let mut out = Vec::new();
        for (session, revisions) in &self.by_session {
            let seen = cursor.get(SessionId(*session)).unwrap_or(RevisionId::ZERO);
            for (_, entry) in revisions.range((Bound::Excluded(seen), Bound::Unbounded)) {
                out.push(entry.claim.clone());
            }
        }
        Ok(out)
    }

    /// Claims the cut admits, in feed order. This is the stored feed, not a
    /// second copy rebuilt from every shard.
    pub fn admitted(&self, admits: impl Fn(&Claim) -> bool) -> Vec<Claim> {
        self.by_session
            .values()
            .flat_map(|revisions| revisions.values())
            .map(|entry| entry.claim.clone())
            .filter(|claim| admits(claim))
            .collect()
    }
}
