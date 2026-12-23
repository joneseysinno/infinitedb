//! Per-id three-way merge. Content and position are separate conflicts.
//!
//! A place claim's position is its payload (the vector key). Its content is
//! the rest of the claim. A move changes only the key. An edit changes only
//! the endpoints or tags. Those two edits merge. A delete changes both, so
//! it conflicts with either (D-050-66).

use crate::claim::{Claim, Endpoint};
use crate::ids::{NodeId, RevisionId};
use crate::kind::{Directionality, KIND_PLACE, Kind, SystemKind, SystemKindNames};
use crate::provenance::Provenance;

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

/// What a side says about an id, split into the two things that can change
/// on their own. A buried id and one that was never written both say
/// nothing, so deleting on both sides agrees whatever the reasons given.
#[derive(Clone, PartialEq, Eq)]
struct Facets {
    /// The claim without who wrote it and when.
    content: Option<Claim>,
    /// A place's key; empty for every other kind.
    position: Option<Vec<u8>>,
}

fn facets_of(claim: Option<&Claim>, names: SystemKindNames) -> Facets {
    let Some(claim) = claim.filter(|claim| !claim.tombstone()) else {
        return Facets {
            content: None,
            position: None,
        };
    };
    let mut content = claim
        .at_revision(RevisionId::ZERO)
        .with_provenance(Provenance::default())
        .with_exhumation(None)
        .with_signatures(Vec::new())
        .with_origin(None);
    let mut position = Vec::new();
    if names.is(claim.kind().as_str(), SystemKind::Place) {
        position = claim.payload().to_vec();
        content = content.with_payload(Vec::new());
    }
    Facets {
        content: Some(content),
        position: Some(position),
    }
}

pub struct IdSides {
    pub id: NodeId,
    pub base: Option<Claim>,
    pub target: Option<Claim>,
    pub source: Option<Claim>,
}

/// Merge one id. The answer is `target` itself when there is nothing to
/// take from `source`. `Ok(None)` means the winning side has no claim.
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
    Ok(combine(
        target,
        source,
        content_from_source,
        position_from_source,
        names,
    ))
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

/// One side whole, or the content of one with the position of the other.
/// A mixed claim is nobody's exact bytes, so signatures are not carried.
fn combine(
    target: Option<Claim>,
    source: Option<Claim>,
    content_from_source: bool,
    position_from_source: bool,
    names: SystemKindNames,
) -> Option<Claim> {
    if content_from_source == position_from_source {
        return if content_from_source { source } else { target };
    }
    let (content, position) = if content_from_source {
        (source, target)
    } else {
        (target, source)
    };
    let (Some(content), Some(position)) = (&content, &position) else {
        return content.or(position);
    };
    if !names.is(content.kind().as_str(), SystemKind::Place) {
        return Some(content.clone());
    }
    let newest = content.revision().max(position.revision());
    let session = if newest.is_global_legacy() {
        content.session()
    } else {
        crate::hlc::SessionId(newest.session())
    };
    Some(
        content
            .at_revision(newest)
            // A legacy global-stream revision names no session of its own.
            .with_session(session)
            .with_payload(position.payload().to_vec())
            .with_signatures(Vec::new())
            .with_origin(None),
    )
}

/// The claims to write and the ids to ask about. A row whose merge comes
/// out as `target` already is adds nothing to `applied`.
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
        let before = facets_of(row.target.as_ref(), names);
        match merge_id_named(row.id, row.base, row.target, row.source, strategy, names) {
            Ok(Some(claim)) if facets_of(Some(&claim), names) != before => applied.push(claim),
            Ok(Some(_)) => {}
            Ok(None) => {}
            Err(conflict) => conflicts.push(*conflict),
        }
    }
    MergeResult { applied, conflicts }
}

/// Whether two claims differ in nothing a merge looks at.
pub(crate) fn says_same(left: &Claim, right: &Claim, names: SystemKindNames) -> bool {
    facets_of(Some(left), names) == facets_of(Some(right), names)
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
    fn a_merge_keeps_tags_and_provenance_and_skips_what_is_already_there() {
        let id = NodeId::from_raw(7);
        let mut tags = crate::tags::TagSet::new();
        tags.insert(crate::tags::TagId(4), 9);
        let base = place(id, RevisionId::legacy(1), b"key-a".to_vec(), ends(2));
        let moved = place(id, RevisionId::legacy(2), b"key-b".to_vec(), ends(2));
        let tagged = base
            .at_revision(RevisionId::legacy(3))
            .with_tags(tags.clone());
        let row = |target: &Claim| IdSides {
            id,
            base: Some(base.clone()),
            target: Some(target.clone()),
            source: Some(tagged.clone()),
        };
        let merged = merge_ids(vec![row(&moved)], MergeStrategy::Interactive);
        assert!(merged.conflicts.is_empty());
        assert_eq!(merged.applied[0].tags(), &tags);
        assert_eq!(merged.applied[0].payload(), b"key-b");
        let again = merge_ids(vec![row(&merged.applied[0])], MergeStrategy::Interactive);
        assert!(again.applied.is_empty() && again.conflicts.is_empty());
    }

    #[test]
    fn a_delete_conflicts_with_a_move_and_agrees_with_a_delete() {
        let id = NodeId::from_raw(7);
        let base = place(id, RevisionId::legacy(1), b"key-a".to_vec(), ends(2));
        let gone = base.at_revision(RevisionId::legacy(2)).with_tombstone(true);
        let moved = place(id, RevisionId::legacy(3), b"key-b".to_vec(), ends(2));
        for (target, source) in [(&gone, &moved), (&moved, &gone)] {
            let sides = || (Some(target.clone()), Some(source.clone()));
            let (t, s) = sides();
            assert!(merge_id(id, Some(base.clone()), t, s, MergeStrategy::Interactive).is_err());
            let (t, s) = sides();
            let kept = merge_id(id, Some(base.clone()), t, s, MergeStrategy::PreferTarget);
            assert_eq!(kept.unwrap().as_ref(), Some(target));
        }
        let merged = merge_ids(
            vec![IdSides {
                id,
                base: Some(base),
                target: Some(gone.clone()),
                source: Some(gone),
            }],
            MergeStrategy::Interactive,
        );
        assert!(merged.applied.is_empty() && merged.conflicts.is_empty());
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
