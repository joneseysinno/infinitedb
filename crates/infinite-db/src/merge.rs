//! Per-id three-way merge. Content and position are separate conflicts.
//!
//! A place claim's position is its payload (the vector key). Its content is
//! its endpoints. A move changes only the key. An edit changes only the
//! endpoints. Those two edits merge.

use crate::claim::{Claim, Endpoint};
use crate::ids::{NodeId, RevisionId};
use crate::kind::{Directionality, KIND_PLACE, Kind, SystemKind, SystemKindNames};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeStrategy {
    PreferTarget,
    PreferSource,
    PreferHigherRevision,
    Interactive,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeConflict {
    pub id: NodeId,
    pub content: bool,
    pub position: bool,
    pub base: Option<Claim>,
    pub target: Option<Claim>,
    pub source: Option<Claim>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeResult {
    pub applied: Vec<Claim>,
    pub conflicts: Vec<MergeConflict>,
}

#[derive(Clone, PartialEq, Eq)]
struct Facets {
    content: Vec<u8>,
    position: Vec<u8>,
}

fn facets_of(claim: Option<&Claim>, names: SystemKindNames) -> Facets {
    let Some(claim) = claim else {
        return Facets {
            content: Vec::new(),
            position: Vec::new(),
        };
    };
    let is_place = names.is(claim.kind().as_str(), SystemKind::Place);
    let position = if is_place {
        claim.payload().to_vec()
    } else {
        Vec::new()
    };
    let mut content = Vec::new();
    content.push(u8::from(claim.tombstone()));
    content.extend_from_slice(claim.kind().as_str().as_bytes());
    content.push(0);
    content.push(match claim.directionality() {
        Directionality::Undirected => 0,
        Directionality::Directed => 1,
    });
    for endpoint in claim.endpoints() {
        content.extend_from_slice(&endpoint.node().raw().to_le_bytes());
        content.push(match endpoint.polarity() {
            crate::kind::Polarity::Tail => 1,
            crate::kind::Polarity::Head => 2,
            crate::kind::Polarity::Neutral => 0,
        });
        content.extend_from_slice(endpoint.role().as_str().as_bytes());
        content.push(0);
        match endpoint.pin() {
            None => content.push(0),
            Some(pin) => {
                content.push(1);
                content.extend_from_slice(&pin.stamp().pack().to_le_bytes());
            }
        }
    }
    if !is_place {
        content.extend_from_slice(claim.payload());
    }
    Facets { content, position }
}

pub struct IdSides {
    pub id: NodeId,
    pub base: Option<Claim>,
    pub target: Option<Claim>,
    pub source: Option<Claim>,
}

/// Merge one id. `Ok(None)` means both sides deleted it.
pub fn merge_id(
    id: NodeId,
    base: Option<Claim>,
    target: Option<Claim>,
    source: Option<Claim>,
    strategy: MergeStrategy,
) -> Result<Option<Claim>, Box<MergeConflict>> {
    merge_id_named(
        id,
        base,
        target,
        source,
        strategy,
        SystemKindNames::default(),
    )
}

/// [`merge_id`] in a database whose system kinds are spelled `names`
/// (D-050-61): only a system `place` splits into content and position.
pub fn merge_id_named(
    id: NodeId,
    base: Option<Claim>,
    target: Option<Claim>,
    source: Option<Claim>,
    strategy: MergeStrategy,
    names: SystemKindNames,
) -> Result<Option<Claim>, Box<MergeConflict>> {
    let base_facets = facets_of(base.as_ref(), names);
    let target_facets = facets_of(target.as_ref(), names);
    let source_facets = facets_of(source.as_ref(), names);
    let content_conflict = target_facets.content != base_facets.content
        && source_facets.content != base_facets.content
        && target_facets.content != source_facets.content;
    let position_conflict = target_facets.position != base_facets.position
        && source_facets.position != base_facets.position
        && target_facets.position != source_facets.position;
    if content_conflict || position_conflict {
        let conflict = MergeConflict {
            id,
            content: content_conflict,
            position: position_conflict,
            base: base.clone(),
            target: target.clone(),
            source: source.clone(),
        };
        return match strategy {
            MergeStrategy::PreferTarget => Ok(target),
            MergeStrategy::PreferSource => Ok(source),
            MergeStrategy::PreferHigherRevision => Ok(higher(target, source)),
            MergeStrategy::Interactive => Err(Box::new(conflict)),
        };
    }
    if source_facets == target_facets {
        return Ok(target);
    }
    let content_from_source = source_facets.content != base_facets.content;
    let position_from_source = source_facets.position != base_facets.position;
    Ok(Some(combine(
        id,
        target.as_ref(),
        source.as_ref(),
        content_from_source,
        position_from_source,
        names,
    )))
}

fn higher(target: Option<Claim>, source: Option<Claim>) -> Option<Claim> {
    match (target, source) {
        (Some(target), Some(source)) => {
            if source.revision() >= target.revision() {
                Some(source)
            } else {
                Some(target)
            }
        }
        (other, None) | (None, other) => other,
    }
}

fn combine(
    id: NodeId,
    target: Option<&Claim>,
    source: Option<&Claim>,
    content_from_source: bool,
    position_from_source: bool,
    names: SystemKindNames,
) -> Claim {
    let content = if content_from_source { source } else { target };
    let position = if position_from_source { source } else { target };
    let donor = content
        .or(position)
        .expect("a merge with no side has nothing to combine");
    let revision = max_revision(target, source);
    let mut claim = Claim::new(
        id,
        revision,
        donor.scope(),
        Kind::new(donor.kind().as_str()),
    )
    // The merged claim carries the winning side's revision, so its writer
    // is that revision's session (CF4). Only a legacy global-stream
    // revision carries no session of its own and keeps the donor's.
    .with_session(if revision.is_global_legacy() {
        donor.session()
    } else {
        crate::hlc::SessionId(revision.session())
    })
    .with_directionality(donor.directionality())
    .with_endpoints(donor.endpoints().to_vec())
    .with_tombstone(donor.tombstone())
    .with_headstone(donor.headstone().cloned())
    .with_exhumation(donor.exhumation().cloned())
    .with_payload_state(donor.payload_state())
    .with_denied(donor.denied())
    // Signatures and an import origin vouch for the donor's exact bytes,
    // which the merged claim does not keep, so they are not carried.
    ;
    claim = match donor.world_validity() {
        Some(validity) => claim.with_world_validity(Some(validity)),
        None => claim.with_world_time(donor.world_time()),
    };
    if names.is(donor.kind().as_str(), SystemKind::Place) {
        let payload = position.map(Claim::payload).unwrap_or_default();
        claim = claim.with_payload(payload.to_vec());
    } else {
        claim = claim.with_payload(donor.payload().to_vec());
    }
    claim
}

fn max_revision(target: Option<&Claim>, source: Option<&Claim>) -> RevisionId {
    match (target.map(Claim::revision), source.map(Claim::revision)) {
        (Some(left), Some(right)) => left.max(right),
        (Some(only), None) | (None, Some(only)) => only,
        (None, None) => RevisionId::ZERO,
    }
}

pub fn merge_ids(rows: Vec<IdSides>, strategy: MergeStrategy) -> MergeResult {
    merge_ids_named(rows, strategy, SystemKindNames::default())
}

/// [`merge_ids`] in a database whose system kinds are spelled `names`.
pub fn merge_ids_named(
    rows: Vec<IdSides>,
    strategy: MergeStrategy,
    names: SystemKindNames,
) -> MergeResult {
    let mut applied = Vec::new();
    let mut conflicts = Vec::new();
    for row in rows {
        match merge_id_named(row.id, row.base, row.target, row.source, strategy, names) {
            Ok(Some(claim)) => applied.push(claim),
            Ok(None) => {}
            Err(conflict) => conflicts.push(*conflict),
        }
    }
    MergeResult { applied, conflicts }
}

/// Endpoints the content facet was built from. Exposed so a test can rebuild a place.
pub fn place(id: NodeId, revision: RevisionId, key: Vec<u8>, endpoints: Vec<Endpoint>) -> Claim {
    Claim::new(id, revision, crate::ids::SpaceId(1), Kind::new(KIND_PLACE))
        .with_directionality(Directionality::Directed)
        .with_endpoints(endpoints)
        .with_payload(key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::SpaceId;
    use crate::kind::{Polarity, Role};

    fn ends(child: u128) -> Vec<Endpoint> {
        vec![
            Endpoint::new(Role::new("container"), NodeId::from_raw(1))
                .with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("child"), NodeId::from_raw(child))
                .with_polarity(Polarity::Head),
        ]
    }

    #[test]
    fn a_move_and_an_edit_merge_without_a_conflict() {
        let id = NodeId::from_raw(7);
        let base = place(id, RevisionId::legacy(1), b"key-a".to_vec(), ends(2));
        let moved = place(id, RevisionId::legacy(2), b"key-b".to_vec(), ends(2));
        let edited = place(id, RevisionId::legacy(3), b"key-a".to_vec(), ends(4));
        let merged = merge_id(
            id,
            Some(base),
            Some(edited),
            Some(moved),
            MergeStrategy::Interactive,
        )
        .unwrap()
        .unwrap();
        assert_eq!(merged.payload(), b"key-b");
        assert_eq!(merged.endpoints()[1].node(), NodeId::from_raw(4));
        assert_eq!(merged.scope(), SpaceId(1));
    }

    #[test]
    fn two_moves_are_a_position_conflict() {
        let id = NodeId::from_raw(7);
        let base = place(id, RevisionId::legacy(1), b"key-a".to_vec(), ends(2));
        let left = place(id, RevisionId::legacy(2), b"key-b".to_vec(), ends(2));
        let right = place(id, RevisionId::legacy(3), b"key-c".to_vec(), ends(2));
        let err = merge_id(
            id,
            Some(base),
            Some(left),
            Some(right),
            MergeStrategy::Interactive,
        )
        .unwrap_err();
        assert!(err.position);
        assert!(!err.content);
    }
}
