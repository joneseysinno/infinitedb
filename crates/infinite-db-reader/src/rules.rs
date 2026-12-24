//! Domain-free checks over admitted claims (D-R16).
//!
//! Callers name the kinds, roles, and extractors. This module does not
//! parse application payloads.

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::claim::Claim;
use infinite_db::ids::NodeId;
use infinite_db::{InfiniteDb, ReadView};

use crate::source::latest;

/// Consumers whose pinned input version no longer matches, closed transitively.
///
/// An input claim of `kind` names a `consumer_role` and a `source_role`.
/// `pin` reads the version the consumer recorded. `version` reads the source
/// version now. A missing source is stale. If A is stale and B reads A, B is
/// stale too.
pub fn staleness_closure(
    claims: &[Claim],
    kind: &str,
    consumer_role: &str,
    source_role: &str,
    pin: impl Fn(&Claim) -> Option<u64>,
    version: impl Fn(NodeId) -> Option<u64>,
) -> Vec<NodeId> {
    let live = latest(claims);
    let mut reads: BTreeMap<NodeId, Vec<(NodeId, Option<u64>)>> = BTreeMap::new();
    for claim in &live {
        if claim.kind().as_str() != kind {
            continue;
        }
        let Some(consumer) = role_node(claim, consumer_role) else {
            continue;
        };
        let Some(source) = role_node(claim, source_role) else {
            continue;
        };
        reads
            .entry(consumer)
            .or_default()
            .push((source, pin(claim)));
    }

    let mut stale = BTreeSet::new();
    for (consumer, inputs) in &reads {
        if inputs.iter().any(|(source, pinned)| {
            version(*source).is_none() || pinned.is_none() || *pinned != version(*source)
        }) {
            stale.insert(*consumer);
        }
    }

    let mut readers: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
    for (consumer, inputs) in &reads {
        for (source, _) in inputs {
            readers.entry(*source).or_default().push(*consumer);
        }
    }
    // Each stale id passes it on once, so the order of the ids is no matter.
    let mut spread: Vec<NodeId> = stale.iter().copied().collect();
    while let Some(source) = spread.pop() {
        for consumer in readers.remove(&source).unwrap_or_default() {
            if stale.insert(consumer) {
                spread.push(consumer);
            }
        }
    }
    stale.into_iter().collect()
}

/// [`staleness_closure`] with core `revision_count` as the current version.
pub fn staleness_closure_at(
    db: &InfiniteDb,
    claims: &[Claim],
    kind: &str,
    consumer_role: &str,
    source_role: &str,
    pin: impl Fn(&Claim) -> Option<u64>,
    view: ReadView<'_>,
) -> Vec<NodeId> {
    staleness_closure(claims, kind, consumer_role, source_role, pin, |id| {
        Some(db.revision_count(id, view, true))
    })
}

/// Whether `role` on `link` denotes `concept` through a live `denotes_kind` edge.
///
/// The denotes edge must name the endpoint as `subject_role` and the concept
/// as `concept_role`.
pub fn typed_endpoint(
    claims: &[Claim],
    link: &Claim,
    role: &str,
    denotes_kind: &str,
    subject_role: &str,
    concept_role: &str,
    concept: NodeId,
) -> bool {
    let Some(subject) = role_node(link, role) else {
        return false;
    };
    latest(claims).into_iter().any(|claim| {
        claim.kind().as_str() == denotes_kind
            && role_node(&claim, subject_role) == Some(subject)
            && role_node(&claim, concept_role) == Some(concept)
    })
}

fn role_node(claim: &Claim, role: &str) -> Option<NodeId> {
    claim
        .endpoints()
        .iter()
        .find(|end| end.role().as_str() == role)
        .map(|end| end.node())
}

#[cfg(test)]
mod tests {
    use super::*;
    use infinite_db::claim::Endpoint;
    use infinite_db::kind::{Kind, Role};
    use infinite_db::{RevisionId, SpaceId};

    fn id(raw: u128) -> NodeId {
        NodeId::from_raw(raw)
    }

    fn input(edge: u128, consumer: u128, source: u128, pin: u64) -> Claim {
        Claim::new(
            id(edge),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("input"),
        )
        .with_endpoints(vec![
            Endpoint::new(Role::new("consumer"), id(consumer)),
            Endpoint::new(Role::new("source"), id(source)),
        ])
        .with_payload(pin.to_le_bytes().to_vec())
    }

    fn pin_of(claim: &Claim) -> Option<u64> {
        let bytes: [u8; 8] = claim.payload().try_into().ok()?;
        Some(u64::from_le_bytes(bytes))
    }

    #[test]
    fn only_the_linked_source_moving_marks_the_consumer() {
        let claims = vec![input(1, 10, 20, 1), input(2, 11, 21, 1)];
        let versions = |node: NodeId| match node.raw() {
            20 => Some(2),
            21 => Some(1),
            _ => None,
        };
        let stale = staleness_closure(&claims, "input", "consumer", "source", pin_of, versions);
        assert_eq!(stale, vec![id(10)]);
    }

    #[test]
    fn a_missing_source_is_stale_and_staleness_closes() {
        let claims = vec![input(1, 10, 20, 1), input(2, 11, 10, 1)];
        let versions = |node: NodeId| match node.raw() {
            10 => Some(1),
            _ => None,
        };
        let stale = staleness_closure(&claims, "input", "consumer", "source", pin_of, versions);
        assert_eq!(stale, vec![id(10), id(11)]);
    }

    /// Each id reads the next one up, so a pass in id order moves one step.
    #[test]
    fn staleness_runs_down_a_chain_in_any_id_order() {
        let count = 100_000;
        let claims: Vec<Claim> = (1..count)
            .map(|node| input(1_000_000 + node, node, node + 1, 1))
            .collect();
        let versions = |node: NodeId| Some(if node == id(count) { 2 } else { 1 });
        let stale = staleness_closure(&claims, "input", "consumer", "source", pin_of, versions);
        assert_eq!(stale.len(), count as usize - 1);
    }

    #[test]
    fn typed_endpoint_requires_a_matching_denotes_edge() {
        let link = Claim::new(id(1), RevisionId::legacy(1), SpaceId(1), Kind::new("uses"))
            .with_endpoints(vec![
                Endpoint::new(Role::new("consumer"), id(10)),
                Endpoint::new(Role::new("source"), id(20)),
            ]);
        let denotes = |concept: u128| {
            Claim::new(
                id(2),
                RevisionId::legacy(1),
                SpaceId(1),
                Kind::new("denotes"),
            )
            .with_endpoints(vec![
                Endpoint::new(Role::new("value"), id(20)),
                Endpoint::new(Role::new("concept"), id(concept)),
            ])
        };
        assert!(typed_endpoint(
            &[link.clone(), denotes(30)],
            &link,
            "source",
            "denotes",
            "value",
            "concept",
            id(30)
        ));
        assert!(!typed_endpoint(
            &[link.clone(), denotes(31)],
            &link,
            "source",
            "denotes",
            "value",
            "concept",
            id(30)
        ));
        assert!(!typed_endpoint(
            std::slice::from_ref(&link),
            &link,
            "source",
            "denotes",
            "value",
            "concept",
            id(30)
        ));
    }
}
