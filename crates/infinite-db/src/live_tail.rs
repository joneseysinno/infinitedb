//! Unsealed claims for one shard. Sealing consumes the whole tail.

use crate::claim::Claim;

#[derive(Debug, Default, Clone)]
pub struct LiveTail {
    claims: Vec<Claim>,
    bytes: usize,
}

impl LiveTail {
    pub fn from_claims(claims: Vec<Claim>) -> Self {
        let mut tail = Self::default();
        for claim in claims {
            tail.push(claim);
        }
        tail
    }

    pub fn push(&mut self, claim: Claim) {
        self.bytes = self.bytes.saturating_add(estimate(&claim));
        self.claims.push(claim);
    }

    pub fn extend(&mut self, claims: Vec<Claim>) {
        for claim in claims {
            self.push(claim);
        }
    }

    pub fn len(&self) -> usize {
        self.claims.len()
    }

    pub fn is_empty(&self) -> bool {
        self.claims.is_empty()
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn claims(&self) -> &[Claim] {
        &self.claims
    }

    pub fn should_seal(&self, max_claims: usize, max_bytes: usize) -> bool {
        !self.claims.is_empty() && (self.claims.len() >= max_claims || self.bytes >= max_bytes)
    }

    pub fn take(&mut self) -> Vec<Claim> {
        self.bytes = 0;
        std::mem::take(&mut self.claims)
    }
}

fn estimate(claim: &Claim) -> usize {
    40 + claim.payload().len()
}
