//! Judgments by subject id. The subject's place key is resolved from the chart
//! index at read time, so a later move does not leave a stale join.

use imbl::OrdMap;

use infinite_db_vkey::VectorKey;

use crate::claim::Claim;
use crate::claim_order::ClaimOrder;
use crate::ids::{NodeId, RevisionId};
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
    /// The newest revision of each judgment and its subject, `None` for a
    /// buried one. Claims can arrive in another order than their stamps, and an
    /// older one changes nothing.
    newest: OrdMap<NodeId, (RevisionId, Option<NodeId>)>,
    /// Which spelling of `judgment` this database reads (D-050-61).
    names: SystemKindNames,
    /// Which revision of a judgment is its latest (D-050-93).
    order: ClaimOrder,
}

impl JudgmentIndex {
    pub fn from_claims(claims: &[Claim]) -> Self {
        Self::from_claims_named(claims, SystemKindNames::default())
    }

    /// The judgments among `claims` in a database whose system kinds are
    /// spelled `names` (D-050-61).
    pub fn from_claims_named(claims: &[Claim], names: SystemKindNames) -> Self {
        Self::from_claims_in(claims, names, ClaimOrder::default())
    }

    /// [`Self::from_claims_named`] for claims of a ledger with this `order`.
    pub(crate) fn from_claims_in(
        claims: &[Claim],
        names: SystemKindNames,
        order: ClaimOrder,
    ) -> Self {
        let mut index = Self {
            names,
            order,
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
        // A tombstone buries whatever it says; it need not name the subject.
        let pin = if claim.tombstone() {
            None
        } else {
            let (Some(endpoint), Some(revision)) = (
                claim.endpoints().first(),
                decode_subject_revision(claim.payload()),
            ) else {
                return;
            };
            let node = endpoint.node();
            Some(SubjectPin { node, revision })
        };
        if let Some((held, subject)) = self.newest.get(&claim.id()) {
            if self.order.is_newer(*held, claim.revision()) {
                return;
            }
            if let Some(subject) = subject {
                self.by_subject.remove(&(*subject, claim.id()));
            }
        }
        let subject = pin.map(|pin| pin.node);
        self.newest.insert(claim.id(), (claim.revision(), subject));
        if let Some(pin) = pin {
            self.by_subject.insert((pin.node, claim.id()), pin);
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
