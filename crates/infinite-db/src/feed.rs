//! Resumable claim feed. A chunk is a slice of the ordered tail, never a gap.
//!
//! A stream opened at a cursor keeps pulling claims admitted after that cursor,
//! so a reader follows later commits without subscribing again.

use crate::claim::Claim;
use crate::ids::RevisionId;
use crate::session::VersionVector;

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FeedError {
    BehindRetention {
        oldest_available: VersionVector,
    },
    /// Derivation did not apply the submitted batches before the deadline.
    NotCaughtUp,
}

impl std::fmt::Display for FeedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FeedError::BehindRetention { .. } => f.write_str("feed cursor is behind retention"),
            FeedError::NotCaughtUp => {
                f.write_str("feed index did not catch up before the deadline")
            }
        }
    }
}

impl std::error::Error for FeedError {}

type Pull = Box<dyn FnMut(&VersionVector) -> Vec<Claim> + Send>;

pub struct FeedStream {
    pending: Vec<Claim>,
    at: usize,
    cursor: VersionVector,
    pull: Option<Pull>,
}

impl FeedStream {
    pub(crate) fn following(claims: Vec<Claim>, cursor: VersionVector, pull: Pull) -> Self {
        Self {
            pending: claims,
            at: 0,
            cursor,
            pull: Some(pull),
        }
    }

    pub fn next_chunk(&mut self, n: usize) -> Vec<Claim> {
        if n == 0 {
            return Vec::new();
        }
        if self.at >= self.pending.len() {
            self.pull_more();
        }
        if self.at >= self.pending.len() {
            return Vec::new();
        }
        let end = (self.at + n).min(self.pending.len());
        let mut chunk = self.pending[self.at..end].to_vec();
        self.at = end;
        if chunk.len() < n {
            self.pull_more();
            let end = (self.at + (n - chunk.len())).min(self.pending.len());
            if self.at < end {
                chunk.extend_from_slice(&self.pending[self.at..end]);
                self.at = end;
            }
        }
        chunk
    }

    pub fn remaining(&self) -> usize {
        self.pending.len().saturating_sub(self.at)
    }

    fn pull_more(&mut self) {
        let Some(pull) = self.pull.as_mut() else {
            return;
        };
        let more = pull(&self.cursor);
        for claim in &more {
            let seen = self.cursor.get(claim.session()).unwrap_or(RevisionId::ZERO);
            if claim.revision() > seen {
                self.cursor.insert(claim.session(), claim.revision());
            }
        }
        self.pending.extend(more);
    }
}
