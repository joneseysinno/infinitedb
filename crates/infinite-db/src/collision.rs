//! Intent-checkpoint collision report.
//!
//! A collision is a value on the success path, not a veto. Storage accepts
//! both claims (contract §4). The 0.4.1 address key is a `NodeId` here.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::intent::IntentCheckpoint;
use crate::shard_view::RevisionList;

/// An id a commit wrote that already had a revision.
///
/// It shares the id's stored history instead of copying it, so a commit to
/// an id with a long history costs the same as one with a short history
/// (D-050-72). [`Self::revisions`] and [`Self::sessions`] walk that history
/// when they are called.
#[derive(Clone)]
pub struct CollisionEvaluation {
    pub node: NodeId,
    /// The id's history once the commit was visible, the commit's own
    /// revisions included.
    history: RevisionList,
    /// What the commit wrote to the id, in the order it wrote it.
    ours: Arc<[(SessionId, RevisionId)]>,
    /// Which of `ours` this evaluation is about.
    at: usize,
}

impl CollisionEvaluation {
    /// The revision this evaluation is about.
    pub fn revision(&self) -> RevisionId {
        self.ours[self.at].1
    }

    /// Every revision other commits gave the id, oldest first, then this
    /// commit's up to [`Self::revision`]. Costs a walk of the id's history.
    pub fn revisions(&self) -> Vec<RevisionId> {
        self.hits().map(|(_, revision)| revision).collect()
    }

    /// The sessions that wrote [`Self::revisions`], sorted, each once.
    pub fn sessions(&self) -> Vec<SessionId> {
        let mut sessions: Vec<_> = self.hits().map(|(session, _)| session).collect();
        sessions.sort();
        sessions.dedup();
        sessions
    }

    fn hits(&self) -> impl Iterator<Item = (SessionId, RevisionId)> + '_ {
        let ours: HashSet<RevisionId> = self.ours.iter().map(|(_, revision)| *revision).collect();
        self.history
            .iter()
            .map(|meta| (meta.session(), meta.revision()))
            .filter(move |(_, revision)| !ours.contains(revision))
            .chain(self.ours[..=self.at].iter().copied())
    }
}

impl std::fmt::Debug for CollisionEvaluation {
    /// Leaves the history out: it can be long.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CollisionEvaluation")
            .field("node", &self.node)
            .field("revision", &self.revision())
            .finish_non_exhaustive()
    }
}

/// Result of a successful intent commit.
///
/// `Ok` means the commit is durable and visible. `Err` means it is not
/// visible now. The one exception is a poisoned session after a failed WAL
/// rollback: reopen may still admit that last intent (D-050-23).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct IntentCommitOutcome {
    pub checkpoint: IntentCheckpoint,
    pub collisions: Vec<CollisionEvaluation>,
    /// Ids where a revision newer than this commit's is already visible, so
    /// latest-live reads do not return this commit's value (D-050-33).
    /// "Latest" is stamp order, and a claim is stamped when it is asserted:
    /// a session that asserted earlier and commits later loses to one that
    /// asserted later. Sorted, each id once.
    pub superseded: Vec<NodeId>,
    /// Version vector after this commit became visible.
    pub vector: crate::session::VersionVector,
}

/// Report the claims in `incoming` whose id already had a revision, stored or
/// from an earlier claim of `incoming`. The first sighting of an id is not a
/// collision.
///
/// `history` gives an id's stored revisions, oldest first. It may hold those
/// of `incoming` already, and they do not count as stored. It is asked once
/// per id.
pub(crate) fn evaluate_with(
    incoming: &[Claim],
    mut history: impl FnMut(NodeId) -> RevisionList,
) -> Vec<CollisionEvaluation> {
    let mut written: BTreeMap<NodeId, Vec<(SessionId, RevisionId)>> = BTreeMap::new();
    for claim in incoming {
        written
            .entry(claim.id())
            .or_default()
            .push((claim.session(), claim.revision()));
    }
    struct Id {
        history: RevisionList,
        ours: Arc<[(SessionId, RevisionId)]>,
        had_prior: bool,
        next: usize,
    }
    let mut ids: BTreeMap<NodeId, Id> = written
        .into_iter()
        .map(|(id, ours)| {
            let history = history(id);
            // Newest first, this passes at most `ours` before it stops.
            let own: HashSet<RevisionId> = ours.iter().map(|(_, revision)| *revision).collect();
            let had_prior = history
                .iter()
                .rev()
                .any(|meta| !own.contains(&meta.revision()));
            let entry = Id {
                history,
                ours: ours.into(),
                had_prior,
                next: 0,
            };
            (id, entry)
        })
        .collect();
    let mut out = Vec::new();
    for claim in incoming {
        let Some(id) = ids.get_mut(&claim.id()) else {
            continue;
        };
        let at = id.next;
        id.next += 1;
        if id.had_prior || at > 0 {
            out.push(CollisionEvaluation {
                node: claim.id(),
                history: id.history.clone(),
                ours: Arc::clone(&id.ours),
                at,
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::SpaceId;
    use crate::kind::Kind;
    use crate::shard_view::{IN_TAIL, RevisionMeta};

    fn claim(id: u128, seq: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("member"),
        )
    }

    fn history(claims: &[Claim]) -> RevisionList {
        claims
            .iter()
            .map(|claim| RevisionMeta::from_claim(claim, IN_TAIL))
            .collect()
    }

    fn revisions(seqs: impl IntoIterator<Item = u64>) -> Vec<RevisionId> {
        seqs.into_iter().map(RevisionId::legacy).collect()
    }

    #[test]
    fn the_first_write_of_an_id_is_not_a_collision() {
        let incoming = vec![claim(1, 1)];
        assert!(evaluate_with(&incoming, |_| history(&incoming)).is_empty());
    }

    #[test]
    fn a_second_revision_is_reported_and_not_rejected() {
        let found = evaluate_with(&[claim(1, 2)], |_| history(&[claim(1, 1), claim(1, 2)]));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].node, NodeId::from_raw(1));
        assert_eq!(found[0].revision(), RevisionId::legacy(2));
        assert_eq!(found[0].revisions(), revisions([1, 2]));
        assert_eq!(found[0].sessions().len(), 1);
    }

    /// A long history, an id written three times in one commit, and a newer
    /// revision from a commit that raced this one.
    #[test]
    fn every_revision_can_still_be_read() {
        let incoming = [claim(1, 201), claim(2, 1), claim(1, 202), claim(1, 203)];
        let stored: Vec<Claim> = (1..=204).map(|seq| claim(1, seq)).collect();
        let found = evaluate_with(&incoming, |id| {
            if id == NodeId::from_raw(1) {
                history(&stored)
            } else {
                history(&incoming[1..2])
            }
        });
        assert_eq!(found.len(), 3, "id 2 is new");
        for (at, evaluation) in found.iter().enumerate() {
            let own = 201..=201 + at as u64;
            assert_eq!(
                evaluation.revisions(),
                revisions((1..=200).chain([204]).chain(own))
            );
        }
    }

    #[test]
    fn a_repeat_inside_one_commit_is_reported() {
        let incoming = [claim(1, 1), claim(1, 2)];
        let found = evaluate_with(&incoming, |_| history(&incoming));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].revisions(), revisions([1, 2]));
    }
}
