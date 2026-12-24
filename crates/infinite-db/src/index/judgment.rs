//! Judgments by subject id. The subject's place key is resolved from the chart
//! index at read time, so a later move does not leave a stale join.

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
    /// By subject, then judgment: one subject can have very many (D-050-84).
    by_subject: OrdMap<(NodeId, NodeId), SubjectPin>,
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
        let key = (endpoint.node(), claim.id());
        if claim.tombstone() {
            self.by_subject.remove(&key);
        } else {
            let node = endpoint.node();
            self.by_subject.insert(key, SubjectPin { node, revision });
        }
    }

    /// In claim order.
    pub fn for_subject(&self, node: NodeId) -> Vec<JudgmentHit> {
        self.by_subject
            .range((node, NodeId::from_raw(0))..)
            .take_while(|((subject, _), _)| *subject == node)
            .map(|((_, claim), subject)| JudgmentHit {
                claim: *claim,
                subject: *subject,
            })
            .collect()
    }

    pub fn subjects(&self) -> Vec<NodeId> {
        let mut subjects: Vec<NodeId> = self.by_subject.keys().map(|key| key.0).collect();
        subjects.dedup();
        subjects
    }

    /// Hits whose subject currently sits on `key`.
    pub fn at_key(
        &self,
        key: &VectorKey,
        key_of: impl Fn(NodeId) -> Option<VectorKey>,
    ) -> Vec<JudgmentHit> {
        let mut hits = Vec::new();
        for node in self.subjects() {
            if key_of(node).as_ref() == Some(key) {
                hits.extend(self.for_subject(node));
            }
        }
        hits.sort_by_key(|hit| hit.claim);
        hits
    }
}
