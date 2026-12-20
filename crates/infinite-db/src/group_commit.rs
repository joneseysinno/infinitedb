//! Group-commit drain.
//!
//! Transplanted from 0.4.1 `engine/group_commit.rs`. A group is a run of claim
//! writes for one shard, cut at a sync barrier or at the frame and byte budgets.

use std::sync::mpsc::{Receiver, TryRecvError};
use std::time::{Duration, Instant};

use crate::catalog::CompactionPolicy;
use crate::claim::Claim;

pub const MAX_GROUP_FRAMES: usize = 4096;
pub const MAX_GROUP_BYTES: usize = 4 * 1024 * 1024;

/// One command on a single shard's queue.
pub enum IoCommand {
    Write(Box<Claim>),
    /// Keep a batch unpublished. The tail file is not written yet.
    WriteHold {
        token: u64,
        claims: Vec<Claim>,
        done: std::sync::mpsc::Sender<std::io::Result<()>>,
    },
    /// Write a held batch to the tail without publishing the view.
    FlushHold {
        token: u64,
        sync: bool,
        done: std::sync::mpsc::Sender<std::io::Result<()>>,
    },
    /// Publish a previously held batch to readers.
    PublishHold {
        token: u64,
        done: std::sync::mpsc::Sender<std::io::Result<()>>,
    },
    /// Seal the tail if it is past the seal limits. Sent after a publish, so
    /// seal I/O never runs inside a multi-shard publish.
    MaybeSeal {
        done: std::sync::mpsc::Sender<std::io::Result<()>>,
    },
    /// A one-shard intent in one step: hold, flush, publish, then seal if
    /// the tail is past its limits. Replies with the flush result (a failed
    /// flush publishes nothing) and, separately, a seal error, which does
    /// not undo the publish (D-050-49).
    CommitOne {
        token: u64,
        claims: Vec<Claim>,
        sync: bool,
        done: std::sync::mpsc::Sender<CommitOneResult>,
    },
    /// Drop a held batch that has not been written to the tail.
    AbortHold {
        token: u64,
        done: std::sync::mpsc::Sender<std::io::Result<()>>,
    },
    /// Fsync the tail. Replies with the tail length and the shard's next
    /// block number, which a checkpoint records together.
    Sync {
        done: std::sync::mpsc::Sender<std::io::Result<(u64, u64)>>,
    },
    /// Seal the live tail into a block. Readers keep the previous view until
    /// the new one is published.
    Seal {
        done: std::sync::mpsc::Sender<std::io::Result<()>>,
    },
    /// Publish a tag index and scope sets built off this thread (D-050-57).
    Install {
        prepared: Box<crate::shard_view::PreparedIndex>,
        /// Gets the replaced views, so their maps are freed off this thread.
        garbage: std::sync::mpsc::Sender<Vec<std::sync::Arc<crate::shard_view::ShardView>>>,
        done: std::sync::mpsc::Sender<std::io::Result<()>>,
    },
    /// Rebuild the tag index and scope sets under the current filters (D-050-56).
    Reindex {
        done: std::sync::mpsc::Sender<std::io::Result<()>>,
    },
    /// Rewrite this shard's blocks under `policy`, then delete the replaced files.
    Compact {
        policy: CompactionPolicy,
        done: std::sync::mpsc::Sender<std::io::Result<()>>,
    },
    Shutdown,
}

/// The answer to [`IoCommand::CommitOne`].
pub struct CommitOneResult {
    /// The flush. `Err` means nothing was published.
    pub published: std::io::Result<()>,
    /// A seal that ran after the publish and failed.
    pub seal_error: Option<std::io::Error>,
}

#[derive(Debug, Default)]
pub struct WriteGroup {
    pub claims: Vec<Claim>,
    pub frame_bytes: usize,
}

impl WriteGroup {
    pub fn is_empty(&self) -> bool {
        self.claims.is_empty()
    }
}

fn estimate_claim_bytes(claim: &Claim) -> usize {
    40 + claim.payload().len()
}

fn push_into_group(group: &mut WriteGroup, cmd: IoCommand) -> Option<IoCommand> {
    match cmd {
        IoCommand::Write(claim) => {
            let claim = *claim;
            group.frame_bytes = group
                .frame_bytes
                .saturating_add(estimate_claim_bytes(&claim));
            group.claims.push(claim);
            None
        }
        barrier => Some(barrier),
    }
}

/// Drain writes after `first`, stopping at a barrier or at the budgets.
pub fn drain_write_group(
    rx: &Receiver<IoCommand>,
    first: IoCommand,
    interval: Duration,
    max_frames: usize,
    max_bytes: usize,
) -> (WriteGroup, Option<IoCommand>) {
    let mut group = WriteGroup::default();
    let started = Instant::now();
    let mut pending_barrier = push_into_group(&mut group, first);

    while pending_barrier.is_none()
        && !group.claims.is_empty()
        && group.claims.len() < max_frames
        && group.frame_bytes < max_bytes
        && started.elapsed() < interval
    {
        match rx.try_recv() {
            Ok(cmd) => {
                if let Some(barrier) = push_into_group(&mut group, cmd) {
                    pending_barrier = Some(barrier);
                }
            }
            Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
        }
    }

    (group, pending_barrier)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{NodeId, RevisionId, SpaceId};
    use crate::kind::Kind;
    use std::sync::mpsc::channel;

    fn claim(n: u128) -> Claim {
        Claim::new(
            NodeId::from_raw(n),
            RevisionId::legacy(n as u64),
            SpaceId(1),
            Kind::new("member"),
        )
    }

    #[test]
    fn a_sync_barrier_ends_the_group() {
        let (tx, rx) = channel();
        tx.send(IoCommand::Write(Box::new(claim(1)))).unwrap();
        tx.send(IoCommand::Write(Box::new(claim(2)))).unwrap();
        let (done, _rx) = channel();
        tx.send(IoCommand::Sync { done }).unwrap();
        let first = rx.recv().unwrap();
        let (group, barrier) = drain_write_group(
            &rx,
            first,
            Duration::from_secs(2),
            MAX_GROUP_FRAMES,
            MAX_GROUP_BYTES,
        );
        assert_eq!(group.claims.len(), 2);
        assert!(matches!(barrier, Some(IoCommand::Sync { .. })));
    }

    #[test]
    fn the_frame_budget_leaves_the_rest_queued() {
        let (tx, rx) = channel();
        for n in 1..6 {
            tx.send(IoCommand::Write(Box::new(claim(n)))).unwrap();
        }
        let first = rx.recv().unwrap();
        let (group, barrier) =
            drain_write_group(&rx, first, Duration::from_secs(2), 2, MAX_GROUP_BYTES);
        assert_eq!(group.claims.len(), 2);
        assert!(barrier.is_none());
        assert!(rx.try_recv().is_ok());
    }
}
