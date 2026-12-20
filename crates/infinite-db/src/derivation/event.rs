//! One admitted claim, the only payload the bus carries.

use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::ids::RevisionId;

#[derive(Debug, Clone)]
pub(crate) struct ClaimEvent {
    #[allow(dead_code)]
    pub claim: Claim,
    pub session: SessionId,
    pub revision: RevisionId,
}

impl ClaimEvent {
    pub(crate) fn from_claim(claim: &Claim) -> Self {
        Self {
            claim: claim.clone(),
            session: claim.session(),
            revision: claim.revision(),
        }
    }
}
