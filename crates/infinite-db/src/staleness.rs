//! Staleness of one claim against the frame it was authored in, and against judgments.

use crate::claim::Claim;
use crate::frame::FrameDefinition;
use crate::ids::RevisionId;
use crate::judgment::{JudgmentRecord, JudgmentVerdict};
use crate::provenance::{AuthoringFrameProvenance, FrameId, ProvenanceError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsultedFrame {
    pub frame_id: FrameId,
    pub as_of: RevisionId,
}

pub fn consulted_from_frame(
    definition: &FrameDefinition,
    as_of_override: Option<RevisionId>,
    allocated: RevisionId,
) -> ConsultedFrame {
    ConsultedFrame {
        frame_id: definition.id,
        as_of: as_of_override
            .or(definition.default_as_of)
            .unwrap_or(allocated),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StalenessDiagnosis {
    Consistent,
    StaleFrame,
    WrongFrame,
    GenuineMistake,
    Condemned,
}

pub fn diagnose_assertion(
    claim: &Claim,
    consulted: ConsultedFrame,
    judgments: &[JudgmentRecord],
) -> StalenessDiagnosis {
    for judgment in judgments {
        if matches!(
            judgment.verdict,
            JudgmentVerdict::Fail | JudgmentVerdict::Conflict
        ) {
            return StalenessDiagnosis::Condemned;
        }
    }
    let Some(provenance) = claim.provenance().authoring.as_ref() else {
        return StalenessDiagnosis::Consistent;
    };
    diagnose_provenance(provenance, consulted)
}

fn diagnose_provenance(
    provenance: &AuthoringFrameProvenance,
    consulted: ConsultedFrame,
) -> StalenessDiagnosis {
    if provenance.frame_id != consulted.frame_id {
        return StalenessDiagnosis::WrongFrame;
    }
    if provenance.as_of < consulted.as_of {
        return StalenessDiagnosis::StaleFrame;
    }
    if provenance.as_of > consulted.as_of {
        return StalenessDiagnosis::GenuineMistake;
    }
    StalenessDiagnosis::Consistent
}

pub fn validate_authoring_provenance(
    provenance: &AuthoringFrameProvenance,
    commit_ceiling: RevisionId,
) -> Result<(), ProvenanceError> {
    if provenance.as_of > commit_ceiling {
        return Err(ProvenanceError::AsOfExceedsCommit {
            as_of: provenance.as_of,
            commit_ceiling,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{NodeId, SpaceId};
    use crate::judgment::{ArbiterId, JudgmentId, SubjectPin};
    use crate::kind::Kind;
    use crate::provenance::Provenance;

    fn claim_with_frame(frame: FrameId, as_of: RevisionId) -> Claim {
        Claim::new(
            NodeId::from_raw(1),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("member"),
        )
        .with_provenance(Provenance {
            authoring: Some(AuthoringFrameProvenance {
                frame_id: frame,
                as_of,
            }),
            computation: None,
        })
    }

    #[test]
    fn diagnose_stale_frame() {
        let claim = claim_with_frame(FrameId(1), RevisionId::legacy(5));
        let consulted = ConsultedFrame {
            frame_id: FrameId(1),
            as_of: RevisionId::legacy(10),
        };
        assert_eq!(
            diagnose_assertion(&claim, consulted, &[]),
            StalenessDiagnosis::StaleFrame
        );
    }

    #[test]
    fn diagnose_condemned_by_judgment() {
        let claim = claim_with_frame(FrameId(1), RevisionId::legacy(10));
        let consulted = ConsultedFrame {
            frame_id: FrameId(1),
            as_of: RevisionId::legacy(10),
        };
        let judgment = JudgmentRecord {
            id: JudgmentId(1),
            arbiter: ArbiterId(1),
            subject: SubjectPin {
                node: NodeId::from_raw(1),
                revision: RevisionId::legacy(1),
            },
            verdict: JudgmentVerdict::Fail,
            rationale: None,
            authoring_frame: None,
        };
        assert_eq!(
            diagnose_assertion(&claim, consulted, &[judgment]),
            StalenessDiagnosis::Condemned
        );
    }
}
