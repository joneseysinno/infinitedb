//! Feed index: claims ordered by `(session, revision)`.
//!
//! Session logs are truncated at a checkpoint, so a resume cannot
//! replay retained log segments. The ordered index is the shape that still
//! answers "claims after this version vector".

use std::collections::BTreeMap;
use std::ops::Bound;

use imbl::OrdMap;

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
    /// instead of scanning every retained claim. The maps share structure, so
    /// publishing a snapshot does not copy the claims.
    by_session: OrdMap<u32, OrdMap<RevisionId, FeedEntry>>,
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
        let present = self.by_session.iter().filter_map(|(session, revisions)| {
            let (revision, _) = revisions.get_max()?;
            Some((SessionId(*session), *revision))
        });
        self.floor = floor
            .materialize(present)
            .iter()
            .map(|(session, rev)| (session.0, *rev))
            .collect();
        let mut kept = OrdMap::new();
        for (session, revisions) in &self.by_session {
            let mut session_kept = OrdMap::new();
            for (revision, entry) in revisions {
                let dropped = self
                    .floor
                    .get(session)
                    .is_some_and(|floor_rev| revision <= floor_rev);
                if !dropped {
                    session_kept.insert(*revision, entry.clone());
                }
            }
            if !session_kept.is_empty() {
                kept.insert(*session, session_kept);
            }
        }
        self.by_session = kept;
    }

    pub fn floor_vector(&self) -> VersionVector {
        VersionVector::from_sessions(
            self.floor
                .iter()
                .map(|(&session, revision)| (SessionId(session), *revision))
                .collect(),
        )
    }

    /// `Err` when `cursor` is older than the retention floor. No partial list.
    pub fn after(&self, cursor: &VersionVector) -> Result<Vec<Claim>, VersionVector> {
        for (session, revision) in cursor.iter() {
            if let Some(floor) = self.floor.get(&session.0) {
                if revision < floor {
                    return Err(self.floor_vector());
                }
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
