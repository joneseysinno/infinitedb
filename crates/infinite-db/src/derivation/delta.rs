//! A claim belongs in a subscriber's delta when it is past that subscriber's
//! watermark and at or below the ceiling the caller asked for.

use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::ids::RevisionId;
use crate::session::VersionVector;

pub(crate) fn claim_in_delta(
    claim: &Claim,
    derivation_wm: &VersionVector,
    rev_ceiling: RevisionId,
    admitted_sessions: Option<&[SessionId]>,
) -> bool {
    let session = claim.session();
    if admitted_sessions.is_some_and(|filter| !filter.contains(&session)) {
        return false;
    }
    let watermark = derivation_wm.get(session).unwrap_or(RevisionId::ZERO);
    claim.revision() > watermark && claim.revision() <= rev_ceiling
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{NodeId, SpaceId};
    use crate::kind::Kind;

    #[test]
    fn the_delta_is_the_open_interval_past_the_watermark() {
        let claim = Claim::new(
            NodeId::from_raw(1),
            RevisionId::legacy(5),
            SpaceId(1),
            Kind::new("member"),
        );
        let mut wm = VersionVector::default();
        wm.0.insert(SessionId(0), RevisionId::legacy(4));
        assert!(claim_in_delta(&claim, &wm, RevisionId::legacy(5), None));
        assert!(!claim_in_delta(&claim, &wm, RevisionId::legacy(4), None));
        wm.0.insert(SessionId(0), RevisionId::legacy(5));
        assert!(!claim_in_delta(&claim, &wm, RevisionId::legacy(9), None));
    }
}
