//! Resumable claim feed. A chunk is a slice of the ordered tail, never a gap.

use crate::claim::Claim;
use crate::session::VersionVector;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedError {
    BehindRetention { oldest_available: VersionVector },
}

impl std::fmt::Display for FeedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FeedError::BehindRetention { .. } => f.write_str("feed cursor is behind retention"),
        }
    }
}

impl std::error::Error for FeedError {}

#[derive(Debug, Clone)]
pub struct FeedStream {
    claims: Vec<Claim>,
    at: usize,
}

impl FeedStream {
    pub(crate) fn from_claims(claims: Vec<Claim>) -> Self {
        Self { claims, at: 0 }
    }

    pub fn next_chunk(&mut self, n: usize) -> Vec<Claim> {
        if n == 0 || self.at >= self.claims.len() {
            return Vec::new();
        }
        let end = (self.at + n).min(self.claims.len());
        let chunk = self.claims[self.at..end].to_vec();
        self.at = end;
        chunk
    }

    pub fn remaining(&self) -> usize {
        self.claims.len().saturating_sub(self.at)
    }
}
