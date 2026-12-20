//! Intent-checkpoint collision report.
//!
//! A collision is a value on the success path, not a veto. Storage accepts
//! both claims (contract §4). The 0.4.1 address key is a `NodeId` here.

use std::collections::BTreeMap;

use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::intent::IntentCheckpoint;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollisionEvaluation {
    pub node: NodeId,
    pub sessions: Vec<SessionId>,
    pub revisions: Vec<RevisionId>,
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

/// Report ids that `incoming` shares with `existing` or with an earlier member
/// of `incoming`. The first sighting of an id is not a collision.
pub fn evaluate(existing: &[Claim], incoming: &[Claim]) -> Vec<CollisionEvaluation> {
    evaluate_with(incoming, |id| {
        existing
            .iter()
            .filter(|claim| claim.id() == id)
            .map(|claim| (claim.session(), claim.revision()))
            .collect()
    })
}

/// Same report as [`evaluate`], loading prior revisions per id.
/// Callers pass a shard lookup so a commit does not clone the database.
pub fn evaluate_with(
    incoming: &[Claim],
    mut existing: impl FnMut(NodeId) -> Vec<(SessionId, RevisionId)>,
) -> Vec<CollisionEvaluation> {
    let mut seen: BTreeMap<NodeId, Vec<(SessionId, RevisionId)>> = BTreeMap::new();
    let mut out = Vec::new();
    for claim in incoming {
        seen.entry(claim.id())
            .or_insert_with(|| existing(claim.id()));
        let prior = seen.get(&claim.id()).cloned().unwrap_or_default();
        if !prior.is_empty() {
            let mut hits = prior;
            hits.push((claim.session(), claim.revision()));
            let mut sessions: Vec<_> = hits.iter().map(|(session, _)| *session).collect();
            sessions.sort();
            sessions.dedup();
            let revisions: Vec<_> = hits.iter().map(|(_, revision)| *revision).collect();
            out.push(CollisionEvaluation {
                node: claim.id(),
                sessions,
                revisions,
            });
        }
        seen.entry(claim.id())
            .or_default()
            .push((claim.session(), claim.revision()));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::SpaceId;
    use crate::kind::Kind;

    fn claim(id: u128, seq: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("member"),
        )
    }

    #[test]
    fn the_first_write_of_an_id_is_not_a_collision() {
        let incoming = vec![claim(1, 1)];
        assert!(evaluate(&[], &incoming).is_empty());
    }

    #[test]
    fn a_second_revision_is_reported_and_not_rejected() {
        let existing = vec![claim(1, 1)];
        let incoming = vec![claim(1, 2)];
        let found = evaluate(&existing, &incoming);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].node, NodeId::from_raw(1));
        assert_eq!(found[0].revisions.len(), 2);
    }
}
