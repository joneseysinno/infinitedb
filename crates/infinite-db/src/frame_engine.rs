//! Resolve a frame: admit testimony, then apply judgment overlays.
//!
//! Overlay resolution is not monotone. [`Database::query_frame`] takes a [`SealedCut`].

use std::collections::{BTreeMap, BTreeSet, HashMap};

use infinite_db_vkey::{contains, intersects_box};

use crate::claim::Claim;
use crate::claim_order::ClaimOrder;
use crate::frame::{TestimonySource, record_admitted_by_source};
use crate::frame_codec::{decode_definition, encode_definition};
use crate::frame_query::{FrameQuery, FrameVersionPin};
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::judgment::{JudgmentRecord, JudgmentVerdict};
use crate::judgment_codec::decode_record;
use crate::kind::{SystemKind, SystemKindNames};
use crate::provenance::FrameId;
use crate::sealed_cut::SealedCut;
use crate::staleness::{ConsultedFrame, StalenessDiagnosis, diagnose_assertion};
use crate::write::Database;

use crate::frame::{FrameDefinition, JudgmentOverlayLayer, OverlayPolicy, VerdictFilter};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedClaim {
    pub claim: Claim,
    pub source: TestimonySource,
    pub judgments: Vec<JudgmentRecord>,
    pub diagnosis: Option<StalenessDiagnosis>,
    pub suppressed: bool,
}

/// ```compile_fail
/// use infinite_db::{Database, FrameId, SpaceId};
/// fn demo(db: &Database) {
///     let _ = db.query_frame(FrameId(1), SpaceId(1));
/// }
/// ```
impl Database {
    pub fn query_frame(
        &self,
        frame: FrameId,
        scope: SpaceId,
        cut: &SealedCut,
    ) -> Result<Vec<ResolvedClaim>, crate::engine_error::EngineError> {
        let definition = self.frame_definition(frame).ok_or_else(|| {
            crate::engine_error::EngineError::Intent(format!("frame {} is not registered", frame.0))
        })?;
        let query = FrameQuery {
            frame_id: frame,
            testimony_space: scope,
            region: None,
            cell: None,
            as_of: definition.default_as_of,
            version_vector: Some(cut.version_pin()),
            options: crate::frame_query::FrameQueryOptions::default(),
        };
        Ok(resolve_frame_in(
            &self.export_claims(),
            &definition,
            &query,
            self.system_kind_names(),
            &self.claim_order,
        ))
    }

    pub fn frame_definition(&self, id: FrameId) -> Option<FrameDefinition> {
        self.export_claims().into_iter().find_map(|claim| {
            if !self
                .system_kind_names()
                .is(claim.kind().as_str(), SystemKind::Frame)
                || claim.tombstone()
            {
                return None;
            }
            decode_definition(claim.payload())
                .ok()
                .filter(|definition| definition.id == id)
        })
    }

    pub fn register_frame(
        &self,
        session: &crate::session::WriteSession,
        definition: FrameDefinition,
    ) -> Result<RevisionId, crate::engine_error::EngineError> {
        let claim = Claim::new(
            NodeId::generate(),
            RevisionId::ZERO,
            definition
                .assertion_scope
                .first_space()
                .unwrap_or(SpaceId(0)),
            self.system_kind_names().kind_for(SystemKind::Frame),
        )
        .with_payload(encode_definition(&definition));
        self.assert_claim(session, claim)
    }
}

impl crate::frame::AssertionScope {
    fn first_space(&self) -> Option<SpaceId> {
        match self {
            crate::frame::AssertionScope::Spaces(spaces) => spaces.first().copied(),
            crate::frame::AssertionScope::Session(_)
            | crate::frame::AssertionScope::Branches(_) => None,
            crate::frame::AssertionScope::Union(parts) => parts.iter().find_map(Self::first_space),
        }
    }
}

pub fn resolve_frame(
    claims: &[Claim],
    definition: &FrameDefinition,
    query: &FrameQuery,
) -> Vec<ResolvedClaim> {
    resolve_frame_named(claims, definition, query, SystemKindNames::default())
}

/// [`resolve_frame`] in a database whose system kinds are spelled `names`
/// (D-050-61).
pub fn resolve_frame_named(
    claims: &[Claim],
    definition: &FrameDefinition,
    query: &FrameQuery,
    names: SystemKindNames,
) -> Vec<ResolvedClaim> {
    resolve_frame_in(claims, definition, query, names, &ClaimOrder::default())
}

/// [`resolve_frame_named`] among claims of a ledger with this `order`.
pub(crate) fn resolve_frame_in(
    claims: &[Claim],
    definition: &FrameDefinition,
    query: &FrameQuery,
    names: SystemKindNames,
    order: &ClaimOrder,
) -> Vec<ResolvedClaim> {
    let sources =
        crate::frame::merge_admission_specs(&definition.assertion_scope, query.testimony_space);
    let pin = query.version_vector.clone().unwrap_or_default();
    let mut resolved = Vec::new();
    for source in sources {
        for claim in visible_latest(claims, &source, query.as_of, &pin, names, order) {
            if !in_region(&claim, query) {
                continue;
            }
            resolved.push(ResolvedClaim {
                claim,
                source: source.clone(),
                judgments: Vec::new(),
                diagnosis: None,
                suppressed: false,
            });
        }
    }
    let judgments = judgments_by_subject_named(claims, names);
    let consulted = ConsultedFrame {
        frame_id: definition.id,
        as_of: query.as_of.unwrap_or(RevisionId::ZERO),
    };
    apply_overlay(
        resolved,
        &definition.judgment_overlay,
        &judgments,
        consulted,
        query.options.include_suppressed,
        query.options.include_diagnosis,
    )
}

fn in_region(claim: &Claim, query: &FrameQuery) -> bool {
    if query.region.is_none() && query.cell.is_none() {
        return true;
    }
    let Ok(key) = infinite_db_vkey::codec::decode(claim.payload()) else {
        return false;
    };
    if query
        .cell
        .as_ref()
        .is_some_and(|cell| !contains(cell, &key))
    {
        return false;
    }
    query
        .region
        .as_ref()
        .is_none_or(|region| intersects_box(&key, region))
}

fn visible_latest(
    claims: &[Claim],
    source: &TestimonySource,
    as_of: Option<RevisionId>,
    pin: &FrameVersionPin,
    names: SystemKindNames,
    order: &ClaimOrder,
) -> Vec<Claim> {
    let mut latest: BTreeMap<NodeId, Claim> = BTreeMap::new();
    for claim in claims {
        if claim.scope() != source.space
            || matches!(
                names.of(claim.kind().as_str()),
                Some(SystemKind::Frame | SystemKind::Judgment)
            )
        {
            continue;
        }
        if !record_admitted_by_source(claim.session().0, source) {
            continue;
        }
        if !under_ceiling(claim, as_of, pin, order) {
            continue;
        }
        latest
            .entry(claim.id())
            .and_modify(|current| {
                if order.is_newer(claim.revision(), current.revision()) {
                    *current = claim.clone();
                }
            })
            .or_insert_with(|| claim.clone());
    }
    latest
        .into_values()
        .filter(|claim| !claim.tombstone())
        .collect()
}

fn under_ceiling(
    claim: &Claim,
    as_of: Option<RevisionId>,
    pin: &FrameVersionPin,
    order: &ClaimOrder,
) -> bool {
    if !pin.is_empty() {
        return pin.admits(claim.session(), claim.revision());
    }
    as_of.is_none_or(|ceiling| !order.is_newer(claim.revision(), ceiling))
}

pub fn judgments_by_subject(
    claims: &[Claim],
) -> HashMap<crate::judgment::SubjectPin, Vec<JudgmentRecord>> {
    judgments_by_subject_named(claims, SystemKindNames::default())
}

/// [`judgments_by_subject`] in a database whose system kinds are spelled
/// `names` (D-050-61).
pub fn judgments_by_subject_named(
    claims: &[Claim],
    names: SystemKindNames,
) -> HashMap<crate::judgment::SubjectPin, Vec<JudgmentRecord>> {
    let mut out: HashMap<crate::judgment::SubjectPin, Vec<JudgmentRecord>> = HashMap::new();
    for claim in claims {
        if !names.is(claim.kind().as_str(), SystemKind::Judgment) || claim.tombstone() {
            continue;
        }
        let Some(subject) = claim.endpoints().first() else {
            continue;
        };
        let Ok(record) = decode_record(claim.payload(), subject.node()) else {
            continue;
        };
        out.entry(record.subject).or_default().push(record);
    }
    out
}

pub fn apply_overlay(
    mut claims: Vec<ResolvedClaim>,
    layers: &[JudgmentOverlayLayer],
    judgments: &HashMap<crate::judgment::SubjectPin, Vec<JudgmentRecord>>,
    consulted: ConsultedFrame,
    include_suppressed: bool,
    include_diagnosis: bool,
) -> Vec<ResolvedClaim> {
    let contested = contested_ids(&claims);
    let select_contested = layers
        .iter()
        .any(|layer| layer.policy == OverlayPolicy::SelectContested);
    for resolved in &mut claims {
        let Some(pin) = pin_of(&resolved.claim) else {
            continue;
        };
        for (index, layer) in layers.iter().enumerate() {
            for record in judgments.get(&pin).into_iter().flatten() {
                if record.arbiter != layer.arbiter
                    || !verdict_matches(&record.verdict, layer.verdict_filter)
                {
                    continue;
                }
                let _ = index;
                resolved.judgments.push(record.clone());
            }
        }
        resolved.suppressed = layers.iter().any(|layer| {
            layer.policy == OverlayPolicy::Suppress
                && resolved
                    .judgments
                    .iter()
                    .any(|record| record.arbiter == layer.arbiter && condemns(&record.verdict))
        });
        if include_diagnosis {
            resolved.diagnosis = Some(diagnose_assertion(
                &resolved.claim,
                consulted,
                &resolved.judgments,
            ));
        }
    }
    claims.retain(|resolved| include_suppressed || !resolved.suppressed);
    if select_contested {
        claims.retain(|resolved| {
            contested.contains(&resolved.claim.id())
                || resolved
                    .judgments
                    .iter()
                    .any(|record| matches!(record.verdict, JudgmentVerdict::Conflict))
        });
    }
    claims
}

fn pin_of(claim: &Claim) -> Option<crate::judgment::SubjectPin> {
    Some(crate::judgment::SubjectPin {
        node: claim.id(),
        revision: claim.revision(),
    })
}

fn contested_ids(claims: &[ResolvedClaim]) -> BTreeSet<NodeId> {
    let mut counts: BTreeMap<NodeId, usize> = BTreeMap::new();
    for resolved in claims {
        *counts.entry(resolved.claim.id()).or_insert(0) += 1;
    }
    counts
        .into_iter()
        .filter(|(_, count)| *count > 1)
        .map(|(id, _)| id)
        .collect()
}

fn verdict_matches(verdict: &JudgmentVerdict, filter: VerdictFilter) -> bool {
    match filter {
        VerdictFilter::Any => true,
        VerdictFilter::Pass => matches!(verdict, JudgmentVerdict::Pass),
        VerdictFilter::Fail => matches!(verdict, JudgmentVerdict::Fail),
        VerdictFilter::Conflict => matches!(verdict, JudgmentVerdict::Conflict),
        VerdictFilter::Annotate => matches!(verdict, JudgmentVerdict::Annotate),
    }
}

fn condemns(verdict: &JudgmentVerdict) -> bool {
    matches!(verdict, JudgmentVerdict::Fail | JudgmentVerdict::Conflict)
}

impl SealedCut {
    pub fn version_pin(&self) -> FrameVersionPin {
        self.vector().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claim::Endpoint;
    use crate::frame::{AssertionScope, OverlayPolicy, VerdictFilter};
    use crate::ids::SpaceId;
    use crate::judgment::{ArbiterId, JudgmentId};
    use crate::judgment_codec::encode_record;
    use crate::kind::{Directionality, Kind, Polarity, Role};
    use crate::provenance::FrameId;

    fn member(id: u128, session: u32, revision: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(revision),
            SpaceId(1),
            Kind::new("member"),
        )
        .with_session(crate::hlc::SessionId(session))
    }

    #[test]
    fn a_session_scope_admits_only_the_listed_sessions() {
        let definition = FrameDefinition {
            id: FrameId(1),
            name: "s1".into(),
            assertion_scope: AssertionScope::Session(vec![crate::hlc::SessionId(1)]),
            judgment_overlay: vec![],
            default_as_of: None,
        };
        let claims = vec![member(1, 1, 1), member(2, 2, 1)];
        let query = FrameQuery {
            frame_id: FrameId(1),
            testimony_space: SpaceId(1),
            region: None,
            cell: None,
            as_of: None,
            version_vector: None,
            options: crate::frame_query::FrameQueryOptions::default(),
        };
        let resolved = resolve_frame(&claims, &definition, &query);
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].claim.id(), NodeId::from_raw(1));
    }

    #[test]
    fn the_later_revision_wins_across_sessions() {
        let definition = FrameDefinition {
            id: FrameId(1),
            name: "both".into(),
            assertion_scope: AssertionScope::Session(vec![
                crate::hlc::SessionId(1),
                crate::hlc::SessionId(2),
            ]),
            judgment_overlay: vec![],
            default_as_of: None,
        };
        let earlier = member(8, 1, 1).with_payload(vec![1]);
        let later = member(8, 2, 5).with_payload(vec![2]);
        let query = FrameQuery {
            frame_id: FrameId(1),
            testimony_space: SpaceId(1),
            region: None,
            cell: None,
            as_of: None,
            version_vector: None,
            options: crate::frame_query::FrameQueryOptions::default(),
        };
        let resolved = resolve_frame(&[later.clone(), earlier], &definition, &query);
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].claim.revision(), RevisionId::legacy(5));
        assert_eq!(resolved[0].claim.payload(), &[2]);
    }

    #[test]
    fn a_version_pin_hides_a_later_revision() {
        let definition = FrameDefinition {
            id: FrameId(1),
            name: "pinned".into(),
            assertion_scope: AssertionScope::Spaces(vec![SpaceId(1)]),
            judgment_overlay: vec![],
            default_as_of: None,
        };
        let mut pin = FrameVersionPin::new();
        pin.insert(crate::hlc::SessionId(1), RevisionId::legacy(2));
        let query = FrameQuery {
            frame_id: FrameId(1),
            testimony_space: SpaceId(1),
            region: None,
            cell: None,
            as_of: None,
            version_vector: Some(pin),
            options: crate::frame_query::FrameQueryOptions::default(),
        };
        let claims = vec![member(3, 1, 2), member(4, 1, 9)];
        let resolved = resolve_frame(&claims, &definition, &query);
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].claim.id(), NodeId::from_raw(3));
    }

    #[test]
    fn suppress_drops_a_condemned_claim_and_select_keeps_a_conflict() {
        let subject = member(5, 1, 1);
        let record = JudgmentRecord {
            id: JudgmentId(1),
            arbiter: ArbiterId(11),
            subject: crate::judgment::SubjectPin {
                node: subject.id(),
                revision: subject.revision(),
            },
            verdict: JudgmentVerdict::Fail,
            rationale: None,
            authoring_frame: None,
        };
        let judgment = Claim::new(
            NodeId::from_raw(50),
            RevisionId::legacy(2),
            SpaceId(1),
            Kind::new(crate::kind::KIND_JUDGMENT),
        )
        .with_endpoints(vec![Endpoint::new(Role::new("subject"), subject.id())])
        .with_payload(encode_record(&record));
        let definition = FrameDefinition {
            id: FrameId(1),
            name: "overlay".into(),
            assertion_scope: AssertionScope::Spaces(vec![SpaceId(1)]),
            judgment_overlay: vec![JudgmentOverlayLayer {
                arbiter: ArbiterId(11),
                policy: OverlayPolicy::Suppress,
                verdict_filter: VerdictFilter::Any,
            }],
            default_as_of: None,
        };
        let query = FrameQuery {
            frame_id: FrameId(1),
            testimony_space: SpaceId(1),
            region: None,
            cell: None,
            as_of: None,
            version_vector: None,
            options: crate::frame_query::FrameQueryOptions::default(),
        };
        let resolved = resolve_frame(&[subject.clone(), judgment], &definition, &query);
        assert!(resolved.is_empty());

        let mut conflict = record.clone();
        conflict.verdict = JudgmentVerdict::Conflict;
        let other = member(6, 1, 1);
        let judgment = Claim::new(
            NodeId::from_raw(51),
            RevisionId::legacy(2),
            SpaceId(1),
            Kind::new(crate::kind::KIND_JUDGMENT),
        )
        .with_endpoints(vec![Endpoint::new(Role::new("subject"), subject.id())])
        .with_payload(encode_record(&conflict));
        let definition = FrameDefinition {
            judgment_overlay: vec![JudgmentOverlayLayer {
                arbiter: ArbiterId(11),
                policy: OverlayPolicy::SelectContested,
                verdict_filter: VerdictFilter::Any,
            }],
            ..definition
        };
        let resolved = resolve_frame(&[subject, other, judgment], &definition, &query);
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].claim.id(), NodeId::from_raw(5));
        let _ = Directionality::Directed;
        let _ = Polarity::Neutral;
    }
}
