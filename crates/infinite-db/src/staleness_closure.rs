//! Freshness of computation inputs, and the downstream claims a stale input marks.
//!
//! Exact revision equality is required. A legacy pin still matches an HLC stamp
//! that carries the same sequence, which is how 0.4.1 treated a pre-HLC pin
//! against a later session stamp.

use crate::claim::Claim;
use crate::computation::InputPin;
use crate::ids::{NodeId, RevisionId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreshnessStatus {
    Fresh,
    Stale,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputFreshness {
    pub pin: InputPin,
    pub observed_revision: RevisionId,
    pub status: FreshnessStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreshnessReport {
    pub claim: NodeId,
    pub inputs: Vec<InputFreshness>,
    pub is_fresh: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaleTarget {
    pub claim: NodeId,
    pub stale_inputs: Vec<InputFreshness>,
    pub depth: usize,
}

pub fn revisions_match_for_freshness(pinned: RevisionId, observed: RevisionId) -> bool {
    if pinned == observed {
        return true;
    }
    pinned.is_global_legacy()
        && !observed.is_global_legacy()
        && pinned.legacy_sequence() == observed.legacy_sequence()
}

pub fn input_freshness(pin: &InputPin, observed_revision: RevisionId) -> InputFreshness {
    let status = if revisions_match_for_freshness(pin.revision, observed_revision) {
        FreshnessStatus::Fresh
    } else {
        FreshnessStatus::Stale
    };
    InputFreshness {
        pin: *pin,
        observed_revision,
        status,
    }
}

pub fn check_computation_freshness(
    claim: &Claim,
    observed: impl Fn(NodeId) -> Option<RevisionId>,
) -> Option<FreshnessReport> {
    let computation = claim.provenance().computation.as_ref()?;
    let mut inputs = Vec::with_capacity(computation.inputs.len());
    let mut is_fresh = true;
    for pin in &computation.inputs {
        let seen = observed(pin.node).unwrap_or(RevisionId::ZERO);
        let entry = input_freshness(pin, seen);
        if entry.status == FreshnessStatus::Stale {
            is_fresh = false;
        }
        inputs.push(entry);
    }
    Some(FreshnessReport {
        claim: claim.id(),
        inputs,
        is_fresh,
    })
}

/// Claims whose lineage pins a superseded revision, followed transitively up to `max_depth`.
pub fn forward_stale(
    claims: &[Claim],
    subject: NodeId,
    pinned: RevisionId,
    max_depth: usize,
) -> Vec<StaleTarget> {
    let observed = latest_revision(claims, subject);
    if revisions_match_for_freshness(pinned, observed) {
        return Vec::new();
    }
    let mut stale_nodes = vec![subject];
    let mut out = Vec::new();
    for depth in 1..=max_depth {
        let mut next = Vec::new();
        for claim in claims {
            if claim.tombstone() || stale_nodes.contains(&claim.id()) {
                continue;
            }
            let Some(report) = check_computation_freshness(claim, |node| {
                if stale_nodes.contains(&node) {
                    Some(RevisionId::ZERO)
                } else {
                    Some(latest_revision(claims, node))
                }
            }) else {
                continue;
            };
            if report.is_fresh {
                continue;
            }
            let stale_inputs: Vec<_> = report
                .inputs
                .into_iter()
                .filter(|entry| entry.status == FreshnessStatus::Stale)
                .collect();
            if stale_inputs.is_empty() {
                continue;
            }
            next.push(claim.id());
            out.push(StaleTarget {
                claim: claim.id(),
                stale_inputs,
                depth,
            });
        }
        if next.is_empty() {
            break;
        }
        stale_nodes.extend(next);
    }
    out
}

pub fn latest_revision(claims: &[Claim], id: NodeId) -> RevisionId {
    claims
        .iter()
        .filter(|claim| claim.id() == id && !claim.tombstone())
        .map(Claim::revision)
        .max()
        .unwrap_or(RevisionId::ZERO)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::computation::ComputationProvenance;
    use crate::hlc::HlcStamp;
    use crate::ids::SpaceId;
    use crate::kind::Kind;
    use crate::provenance::Provenance;

    fn derived(pin_rev: RevisionId) -> Claim {
        Claim::new(
            NodeId::from_raw(9),
            RevisionId::legacy(5),
            SpaceId(1),
            Kind::new("derived"),
        )
        .with_provenance(Provenance {
            authoring: None,
            computation: Some(ComputationProvenance {
                inputs: vec![InputPin {
                    node: NodeId::from_raw(4),
                    revision: pin_rev,
                }],
            }),
        })
    }

    #[test]
    fn fresh_when_the_revision_matches() {
        let claim = derived(RevisionId::legacy(3));
        let report = check_computation_freshness(&claim, |_| Some(RevisionId::legacy(3))).unwrap();
        assert!(report.is_fresh);
    }

    #[test]
    fn stale_when_the_input_is_superseded() {
        let claim = derived(RevisionId::legacy(3));
        let report = check_computation_freshness(&claim, |_| Some(RevisionId::legacy(7))).unwrap();
        assert!(!report.is_fresh);
        assert_eq!(report.inputs[0].status, FreshnessStatus::Stale);
    }

    #[test]
    fn a_legacy_pin_matches_an_hlc_stamp_with_the_same_sequence() {
        let claim = derived(RevisionId::legacy(3));
        let observed = RevisionId::from_stamp(HlcStamp {
            physical_ms: 0,
            logical: 0,
            session: 2,
            sequence: 3,
        });
        let report = check_computation_freshness(&claim, |_| Some(observed)).unwrap();
        assert!(report.is_fresh);
    }

    #[test]
    fn a_superseded_input_marks_the_derived_claim() {
        let upstream = Claim::new(
            NodeId::from_raw(4),
            RevisionId::legacy(7),
            SpaceId(1),
            Kind::new("member"),
        );
        let claim = derived(RevisionId::legacy(3));
        let stale = forward_stale(
            &[upstream, claim],
            NodeId::from_raw(4),
            RevisionId::legacy(3),
            3,
        );
        assert_eq!(stale.len(), 1);
        assert_eq!(stale[0].claim, NodeId::from_raw(9));
    }
}
