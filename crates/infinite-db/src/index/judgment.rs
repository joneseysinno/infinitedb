//! Judgments by subject id. The subject's place key is resolved from the chart
//! index at read time, so a later move does not leave a stale join.

use super::shared_vec::SharedVec;
use imbl::OrdMap;

use infinite_db_vkey::VectorKey;

use crate::claim::Claim;
use crate::ids::NodeId;
use crate::judgment::SubjectPin;
use crate::judgment_codec::decode_subject_revision;
use crate::kind::{SystemKind, SystemKindNames};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JudgmentHit {
    pub claim: NodeId,
    pub subject: SubjectPin,
}

#[derive(Debug, Clone, Default)]
pub struct JudgmentIndex {
    by_subject: OrdMap<NodeId, SharedVec<JudgmentHit>>,
    /// Which spelling of `judgment` this database reads (D-050-61).
    names: SystemKindNames,
}

impl JudgmentIndex {
    pub fn from_claims(claims: &[Claim]) -> Self {
        Self::from_claims_named(claims, SystemKindNames::default())
    }

    /// The judgments among `claims` in a database whose system kinds are
    /// spelled `names` (D-050-61).
    pub fn from_claims_named(claims: &[Claim], names: SystemKindNames) -> Self {
        let mut index = Self {
            names,
            ..Self::default()
        };
        index.admit(claims);
        index
    }

    pub fn admit(&mut self, claims: &[Claim]) {
        for claim in claims {
            self.admit_one(claim);
        }
    }

    fn admit_one(&mut self, claim: &Claim) {
        if !self.names.is(claim.kind().as_str(), SystemKind::Judgment) {
            return;
        }
        let Some(endpoint) = claim.endpoints().first() else {
            return;
        };
        let Some(revision) = decode_subject_revision(claim.payload()) else {
            return;
        };
        let bucket = self.by_subject.entry(endpoint.node()).or_default();
        bucket.retain(|hit| hit.claim != claim.id());
        if claim.tombstone() {
            return;
        }
        bucket.push_back(JudgmentHit {
            claim: claim.id(),
            subject: SubjectPin {
                node: endpoint.node(),
                revision,
            },
        });
    }

    pub fn for_subject(&self, node: NodeId) -> Vec<JudgmentHit> {
        let mut hits: Vec<JudgmentHit> = self
            .by_subject
            .get(&node)
            .map(|bucket| bucket.iter().cloned().collect())
            .unwrap_or_default();
        hits.sort_by_key(|hit| hit.claim);
        hits
    }

    pub fn subjects(&self) -> Vec<NodeId> {
        self.by_subject.keys().copied().collect()
    }

    /// Hits whose subject currently sits on `key`.
    pub fn at_key(
        &self,
        key: &VectorKey,
        key_of: impl Fn(NodeId) -> Option<VectorKey>,
    ) -> Vec<JudgmentHit> {
        let mut hits = Vec::new();
        for (node, bucket) in &self.by_subject {
            if key_of(*node).as_ref() == Some(key) {
                hits.extend(bucket.iter().cloned());
            }
        }
        hits.sort_by_key(|hit| hit.claim);
        hits
    }
}
