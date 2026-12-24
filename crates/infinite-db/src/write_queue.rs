//! One bounded queue and one I/O thread per id-hash shard.
//!
//! Routing is `hash(NodeId) mod N`. The thread owns the shard's tail file and
//! its sealed blocks. Writers only send on this shard's channel. Readers load
//! the published view and do not take the queue.

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::claim::Claim;
use crate::group_commit::{
    CommitOneResult, IoCommand, MAX_GROUP_BYTES, MAX_GROUP_FRAMES, drain_write_group,
};
use crate::ids::NodeId;
use crate::lock_audit::{LockSite, note_lock, unwrap_lock};
use crate::seal_pool::SealPool;
use crate::shard::{Sealer, ShardState};
use crate::shard_log::{LogFormat, ShardLog, shard_path};
use crate::shard_view::{ShardViewHandle, claims_for};

/// `NodeId` bytes mixed into a shard slot. Stable for a given `n`.
pub fn shard_index(id: NodeId, shard_count: usize) -> usize {
    debug_assert!(shard_count > 0);
    let mixed = id.raw().wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (mixed as usize) % shard_count
}

fn broken() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "shard I/O thread stopped")
}

/// A shard command that has been sent; [`Pending::wait`] takes its answer.
pub struct Pending(std::sync::mpsc::Receiver<io::Result<()>>);

impl Pending {
    pub fn wait(self) -> io::Result<()> {
        self.0.recv().map_err(|_| broken())?
    }
}

/// One shard's commands and the state they run against.
struct Actor {
    rx: Receiver<IoCommand>,
    state: ShardState,
    log: ShardLog,
    interval: Duration,
    carried: Option<IoCommand>,
    /// Answers held back until the seal under way is done, because the tail
    /// behind it has grown too large (D-050-80).
    waiting: Vec<Box<dyn FnOnce() + Send>>,
}

impl Actor {
    /// Finish the seal under way and let the commits that waited go on.
    fn settle(&mut self) {
        self.state.settle(&mut self.log);
        for answer in self.waiting.drain(..) {
            answer();
        }
    }
}

enum Turn {
    /// The queue is empty.
    Idle,
    /// The budget ran out with commands left.
    More,
    /// Shutdown, a closed queue, or a failed write.
    Stopped,
}

/// Commands one shard runs before a pool thread moves on, so a busy shard
/// cannot starve the others.
const TURN_BUDGET: usize = 64;

/// A shard as the pool sees it: its actor, and whether it is queued.
struct Slot {
    actor: Mutex<Option<Actor>>,
    /// Set while the slot is in the ready queue or being run.
    scheduled: AtomicBool,
    /// Dropped when the actor stops; `ShardQueue::drop` waits on it.
    stopped: Mutex<Option<std::sync::mpsc::Sender<()>>>,
}

#[derive(Default)]
struct Ready {
    queue: std::collections::VecDeque<Arc<Slot>>,
    closed: bool,
}

/// A fixed set of I/O threads that runs every shard's commands
/// (D-050-55). A shard is run by one thread at a time, so its commands keep
/// their order; shards outnumbering threads take turns.
pub struct IoPool {
    shared: Arc<IoShared>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    seals: Arc<SealPool>,
}

/// What the threads hold. Not the pool itself: it would then never drop, and
/// its threads would outlive the database.
#[derive(Default)]
struct IoShared {
    ready: Mutex<Ready>,
    wake: std::sync::Condvar,
}

impl IoPool {
    /// `threads` workers; zero means one per available CPU.
    pub fn start(threads: usize) -> io::Result<Arc<Self>> {
        let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
        let threads = if threads == 0 { cpus } else { threads };
        let pool = Arc::new(Self {
            shared: Arc::default(),
            threads: Mutex::new(Vec::new()),
            seals: SealPool::start(threads.min(cpus) / 2)?,
        });
        for n in 0..threads {
            let shared = Arc::clone(&pool.shared);
            let handle = std::thread::Builder::new()
                .name(format!("shard-io-{n}"))
                .spawn(move || shared.run())?;
            unwrap_lock(&pool.threads).push(handle);
        }
        Ok(pool)
    }

    /// Threads that run shard commands.
    pub(crate) fn io_threads(&self) -> usize {
        unwrap_lock(&self.threads).len()
    }

    /// Shard threads and the threads that write their blocks.
    pub fn threads(&self) -> usize {
        unwrap_lock(&self.threads).len() + self.seals.threads()
    }
}

impl IoShared {
    fn schedule(&self, slot: &Arc<Slot>) {
        if !slot.scheduled.swap(true, Ordering::SeqCst) {
            unwrap_lock(&self.ready).queue.push_back(Arc::clone(slot));
            self.wake.notify_one();
        }
    }

    fn run(&self) {
        loop {
            let slot = {
                let mut ready = unwrap_lock(&self.ready);
                loop {
                    if let Some(slot) = ready.queue.pop_front() {
                        break slot;
                    }
                    if ready.closed {
                        return;
                    }
                    ready = self
                        .wake
                        .wait(ready)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
            };
            let outcome = {
                let mut actor = unwrap_lock(&slot.actor);
                match actor.as_mut() {
                    None => Turn::Stopped,
                    Some(running) => match turn(running, TURN_BUDGET) {
                        Turn::Stopped => {
                            *actor = None;
                            unwrap_lock(&slot.stopped).take();
                            Turn::Stopped
                        }
                        other => other,
                    },
                }
            };
            match outcome {
                Turn::More => {
                    unwrap_lock(&self.ready).queue.push_back(slot);
                    self.wake.notify_one();
                }
                Turn::Idle => {
                    slot.scheduled.store(false, Ordering::SeqCst);
                    // A command sent after the queue looked empty but before
                    // the flag cleared found it set and did not schedule:
                    // look once more, and keep what arrived for the next turn.
                    let arrived = {
                        let mut actor = unwrap_lock(&slot.actor);
                        let sealed = actor
                            .as_mut()
                            .is_some_and(|running| running.state.seal_ready());
                        match actor.as_mut() {
                            Some(_) if sealed => true,
                            Some(running) if running.carried.is_none() => {
                                match running.rx.try_recv() {
                                    Ok(cmd) => {
                                        running.carried = Some(cmd);
                                        true
                                    }
                                    Err(_) => false,
                                }
                            }
                            Some(_) => true,
                            None => false,
                        }
                    };
                    if arrived {
                        self.schedule(&slot);
                    }
                }
                Turn::Stopped => {}
            }
        }
    }
}

impl Drop for IoPool {
    fn drop(&mut self) {
        unwrap_lock(&self.shared.ready).closed = true;
        self.shared.wake.notify_all();
        let current = std::thread::current().id();
        for handle in std::mem::take(&mut *unwrap_lock(&self.threads)) {
            // The last pool handle can drop on a pool thread; it cannot
            // join itself.
            if handle.thread().id() != current {
                let _ = handle.join();
            }
        }
    }
}

pub struct ShardQueue {
    tx: SyncSender<IoCommand>,
    view: Arc<ShardViewHandle>,
    slot: Arc<Slot>,
    pool: Arc<IoPool>,
    /// Closed when the actor stops.
    stopped: Mutex<Option<Receiver<()>>>,
    sealing: Arc<AtomicBool>,
    pause: Arc<AtomicBool>,
}

impl ShardQueue {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        root: &Path,
        index: usize,
        preloaded: Vec<Claim>,
        capacity: usize,
        interval: Duration,
        seal_claims: usize,
        seal_bytes: usize,
        cache: Arc<crate::block_cache::BlockCache>,
    ) -> io::Result<Arc<Self>> {
        Self::spawn_with(
            root,
            index,
            preloaded,
            capacity,
            interval,
            seal_claims,
            seal_bytes,
            cache,
            None,
        )
    }

    /// [`Self::spawn`], with a durability window that seals wait on.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_with(
        root: &Path,
        index: usize,
        preloaded: Vec<Claim>,
        capacity: usize,
        interval: Duration,
        seal_claims: usize,
        seal_bytes: usize,
        cache: Arc<crate::block_cache::BlockCache>,
        window: Option<Arc<crate::durability::DurabilityWindow>>,
    ) -> io::Result<Arc<Self>> {
        Self::spawn_in(
            &IoPool::start(1)?,
            root,
            index,
            crate::block_codec::load_shard_blocks(root, index as u16)?,
            preloaded,
            capacity,
            interval,
            seal_claims,
            seal_bytes,
            cache,
            window,
            crate::shard_view::all_filters(),
        )
    }

    /// [`Self::spawn_with`], run by `pool`'s threads (D-050-55), over
    /// `blocks`, which [`crate::block_codec::load_shard_blocks`] read.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_in(
        pool: &Arc<IoPool>,
        root: &Path,
        index: usize,
        blocks: crate::block_codec::ShardBlocks,
        preloaded: Vec<Claim>,
        capacity: usize,
        interval: Duration,
        seal_claims: usize,
        seal_bytes: usize,
        cache: Arc<crate::block_cache::BlockCache>,
        window: Option<Arc<crate::durability::DurabilityWindow>>,
        filters: crate::shard_view::ViewFilters,
    ) -> io::Result<Arc<Self>> {
        let path = shard_path(root, index);
        let log = ShardLog::open(&path, LogFormat::of_database(root)?)?;
        let view = Arc::new(ShardViewHandle::with_filters(filters));
        let mut state = ShardState::open(
            root,
            index as u16,
            blocks,
            preloaded,
            Arc::clone(&view),
            seal_claims,
            seal_bytes,
            cache,
        )?;
        state.set_window(window);
        let (tx, rx) = sync_channel(capacity.max(1));
        let (stopped_tx, stopped_rx) = std::sync::mpsc::channel();
        let slot = Arc::new(Slot {
            actor: Mutex::new(None),
            scheduled: AtomicBool::new(false),
            stopped: Mutex::new(Some(stopped_tx)),
        });
        let sealing = Arc::new(AtomicBool::new(false));
        let pause = Arc::new(AtomicBool::new(false));
        let (weak_slot, weak_pool) = (Arc::downgrade(&slot), Arc::downgrade(&pool.shared));
        state.set_sealer(Sealer {
            pool: Arc::clone(&pool.seals),
            wake: Arc::new(move || {
                if let (Some(slot), Some(pool)) = (weak_slot.upgrade(), weak_pool.upgrade()) {
                    pool.schedule(&slot);
                }
            }),
            sealing: Arc::clone(&sealing),
            pause: Arc::clone(&pause),
        });
        *unwrap_lock(&slot.actor) = Some(Actor {
            rx,
            state,
            log,
            interval,
            carried: None,
            waiting: Vec::new(),
        });
        Ok(Arc::new(Self {
            tx,
            view,
            slot,
            pool: Arc::clone(pool),
            stopped: Mutex::new(Some(stopped_rx)),
            sealing,
            pause,
        }))
    }

    /// Whether a block of this shard is being written.
    pub(crate) fn is_sealing(&self) -> bool {
        self.sealing.load(Ordering::SeqCst)
    }

    /// Start no more seals until this is called with `false`, unless the
    /// tail outgrows what may wait.
    pub(crate) fn pause_seals(&self, pause: bool) {
        self.pause.store(pause, Ordering::SeqCst);
    }

    /// Keep `claims` unpublished. The tail file is not written yet.
    pub fn hold_batch(&self, token: u64, claims: Vec<Claim>) -> io::Result<()> {
        if claims.is_empty() {
            return Ok(());
        }
        self.call(|done| IoCommand::WriteHold {
            token,
            claims,
            done,
        })
    }

    pub fn flush_held(&self, token: u64) -> io::Result<()> {
        self.flush_held_sync(token, true)
    }

    pub fn flush_held_sync(&self, token: u64, sync: bool) -> io::Result<()> {
        self.call(|done| IoCommand::FlushHold { token, sync, done })
    }

    pub fn publish_held(&self, token: u64) -> io::Result<()> {
        self.call(|done| IoCommand::PublishHold { token, done })
    }

    /// Seal the tail if it is past the seal limits.
    pub fn maybe_seal(&self) -> io::Result<()> {
        self.call(|done| IoCommand::MaybeSeal { done })
    }

    pub fn abort_held(&self, token: u64) -> io::Result<()> {
        self.call(|done| IoCommand::AbortHold { token, done })
    }

    /// Fsync the tail. Returns its length and the next block number.
    pub fn sync(&self) -> io::Result<(u64, u64)> {
        self.start_sync()?.recv().map_err(|_| broken())?
    }

    /// [`Self::sync`] without waiting for its answer.
    pub(crate) fn start_sync(&self) -> io::Result<Receiver<io::Result<(u64, u64)>>> {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        self.send(IoCommand::Sync { done: done_tx })
            .map_err(|_| broken())?;
        Ok(done_rx)
    }

    pub fn seal(&self) -> io::Result<()> {
        self.call(|done| IoCommand::Seal { done })
    }

    pub fn compact(&self, policy: crate::catalog::CompactionPolicy) -> io::Result<()> {
        self.call(|done| IoCommand::Compact { policy, done })
    }

    /// Rebuild the tag index under the database's current tag filter, on
    /// the shard's own thread (D-050-56).
    pub fn reindex(&self) -> io::Result<()> {
        self.call(|done| IoCommand::Reindex { done })
    }

    /// Publish maps built off the shard thread, catching up on what was
    /// written since their base view (D-050-57).
    /// The replaced views go to `garbage`, so their maps are freed by the
    /// caller, not on the shard thread.
    pub fn install(
        &self,
        prepared: crate::shard_view::PreparedIndex,
        garbage: std::sync::mpsc::Sender<Vec<Arc<crate::shard_view::ShardView>>>,
    ) -> io::Result<()> {
        self.call(|done| IoCommand::Install {
            prepared: Box::new(prepared),
            garbage,
            done,
        })
    }

    /// Send a hold without waiting for it. A commit sends one command to
    /// every shard it touches, then waits for all of them, so the shards'
    /// I/O threads work at the same time instead of one after another.
    pub fn start_hold(&self, token: u64, claims: Vec<Claim>) -> io::Result<Pending> {
        self.start(|done| IoCommand::WriteHold {
            token,
            claims,
            done,
        })
    }

    pub fn start_flush(&self, token: u64, sync: bool) -> io::Result<Pending> {
        self.start(|done| IoCommand::FlushHold { token, sync, done })
    }

    pub fn start_publish(&self, token: u64) -> io::Result<Pending> {
        self.start(|done| IoCommand::PublishHold { token, done })
    }

    pub fn start_maybe_seal(&self) -> io::Result<Pending> {
        self.start(|done| IoCommand::MaybeSeal { done })
    }

    fn start(
        &self,
        command: impl FnOnce(std::sync::mpsc::Sender<io::Result<()>>) -> IoCommand,
    ) -> io::Result<Pending> {
        note_lock(LockSite::ShardQueue);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        self.send(command(done_tx)).map_err(|_| broken())?;
        Ok(Pending(done_rx))
    }

    /// Hold, flush, publish and maybe seal a one-shard intent with one
    /// round trip to the I/O thread instead of four.
    pub fn commit_one(
        &self,
        token: u64,
        claims: Vec<Claim>,
        sync: bool,
    ) -> io::Result<CommitOneResult> {
        note_lock(LockSite::ShardQueue);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        self.send(IoCommand::CommitOne {
            token,
            claims,
            sync,
            done: done_tx,
        })
        .map_err(|_| broken())?;
        done_rx.recv().map_err(|_| broken())
    }

    /// Queue `command` and make sure a pool thread will run this shard.
    fn send(&self, command: IoCommand) -> Result<(), ()> {
        self.tx.send(command).map_err(drop)?;
        self.pool.shared.schedule(&self.slot);
        Ok(())
    }

    fn call(
        &self,
        command: impl FnOnce(std::sync::mpsc::Sender<io::Result<()>>) -> IoCommand,
    ) -> io::Result<()> {
        note_lock(LockSite::ShardQueue);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        self.send(command(done_tx)).map_err(|_| broken())?;
        done_rx.recv().map_err(|_| broken())?
    }

    /// Claims visible to a reader. This loads the published view and does not
    /// take the shard queue.
    pub fn snapshot(&self) -> Vec<Claim> {
        self.view.load().claims()
    }

    pub fn claims_for(&self, id: NodeId) -> Vec<Claim> {
        claims_for(&self.view.load(), id)
    }

    pub fn view(&self) -> std::sync::Arc<crate::shard_view::ShardView> {
        self.view.load()
    }

    pub fn occupancy(&self) -> usize {
        self.view.load().len()
    }
}

impl Drop for ShardQueue {
    fn drop(&mut self) {
        let _ = self.send(IoCommand::Shutdown);
        if let Some(stopped) = unwrap_lock(&self.stopped).take() {
            // Closed once the actor has run its last command.
            let _ = stopped.recv();
        }
    }
}

/// Run up to `budget` commands of one shard (D-050-55). A pool thread
/// calls this while it holds the shard, so one shard's commands still run
/// one at a time and in order.
fn turn(actor: &mut Actor, budget: usize) -> Turn {
    let turn = run_commands(actor, budget);
    if matches!(turn, Turn::Stopped) {
        // The block being written is this shard's last word on its files.
        actor.settle();
    }
    turn
}

fn run_commands(actor: &mut Actor, budget: usize) -> Turn {
    let mut done_count = 0usize;
    loop {
        // Also after a command that finished the seal itself.
        if actor.state.seal_ready() || !actor.state.must_wait() && !actor.waiting.is_empty() {
            actor.settle();
        }
        let Actor {
            rx,
            state,
            log,
            interval,
            carried,
            waiting,
        } = actor;
        let interval = *interval;
        if done_count >= budget {
            return Turn::More;
        }
        done_count += 1;
        // A hold or seal command that ended a write group runs first.
        let cmd = match carried.take() {
            Some(cmd) => cmd,
            None => match rx.try_recv() {
                Ok(cmd) => cmd,
                Err(std::sync::mpsc::TryRecvError::Empty) => return Turn::Idle,
                Err(std::sync::mpsc::TryRecvError::Disconnected) => return Turn::Stopped,
            },
        };
        if matches!(cmd, IoCommand::Shutdown) {
            return Turn::Stopped;
        }
        match cmd {
            IoCommand::WriteHold {
                token,
                claims,
                done,
            } => {
                state.hold(token, claims);
                let _ = done.send(Ok(()));
                continue;
            }
            IoCommand::FlushHold { token, sync, done } => {
                let _ = done.send(state.flush_held(token, log, sync));
                continue;
            }
            IoCommand::PublishHold { token, done } => {
                // No seal here: a multi-shard publish holds the publish gate
                // around this call, and seal I/O would stall readers (C3).
                state.publish_held(token);
                let _ = done.send(Ok(()));
                continue;
            }
            IoCommand::MaybeSeal { done } => {
                let result = state.maybe_seal(log);
                let answer = move || drop(done.send(result));
                if state.must_wait() {
                    waiting.push(Box::new(answer));
                } else {
                    answer();
                }
                continue;
            }
            IoCommand::CommitOne {
                token,
                claims,
                sync,
                done,
            } => {
                state.hold(token, claims);
                let published = state.flush_held(token, log, sync);
                if published.is_err() {
                    state.abort_held(token);
                    let _ = done.send(CommitOneResult {
                        published,
                        seal_error: None,
                    });
                    continue;
                }
                // One shard: the publish is one view swap, so no reader
                // can see half of it, and no publish gate is needed.
                state.publish_held(token);
                let seal_error = state.maybe_seal(log).err();
                let answer = move || {
                    let _ = done.send(CommitOneResult {
                        published,
                        seal_error,
                    });
                };
                if state.must_wait() {
                    waiting.push(Box::new(answer));
                } else {
                    answer();
                }
                continue;
            }
            IoCommand::AbortHold { token, done } => {
                state.abort_held(token);
                let _ = done.send(Ok(()));
                continue;
            }
            other => {
                let (group, barrier) =
                    drain_write_group(rx, other, interval, MAX_GROUP_FRAMES, MAX_GROUP_BYTES);
                let mut failed: Option<io::Error> = None;
                let mut accepted = Vec::with_capacity(group.claims.len());
                for claim in group.claims {
                    if let Err(err) = log.append(std::slice::from_ref(&claim)) {
                        failed = Some(err);
                        break;
                    }
                    accepted.push(claim);
                }
                if !accepted.is_empty() {
                    state.push_all(accepted);
                }
                if failed.is_none() {
                    if let Err(err) = state.maybe_seal(log) {
                        failed = Some(err);
                    }
                }
                let stop = match barrier {
                    Some(IoCommand::Sync { done }) => {
                        let result = match failed.take() {
                            Some(err) => Err(err),
                            None => state.sync(log),
                        };
                        let _ = done.send(result);
                        false
                    }
                    Some(IoCommand::Seal { done }) => {
                        let result = match failed.take() {
                            Some(err) => Err(err),
                            None => state.seal(log),
                        };
                        let _ = done.send(result);
                        false
                    }
                    Some(IoCommand::Install {
                        prepared,
                        garbage,
                        done,
                    }) => {
                        let result = match failed.take() {
                            Some(err) => Err(err),
                            None => {
                                let _ = garbage.send(state.install(*prepared));
                                Ok(())
                            }
                        };
                        let _ = done.send(result);
                        false
                    }
                    Some(IoCommand::Reindex { done }) => {
                        let result = match failed.take() {
                            Some(err) => Err(err),
                            None => {
                                state.reindex();
                                Ok(())
                            }
                        };
                        let _ = done.send(result);
                        false
                    }
                    Some(IoCommand::Compact { policy, done }) => {
                        let result = match failed.take() {
                            Some(err) => Err(err),
                            None => state.compact(policy, log),
                        };
                        let _ = done.send(result);
                        false
                    }
                    Some(IoCommand::Shutdown) => true,
                    None => failed.is_some(),
                    // A write never ends a group; it joins it.
                    Some(IoCommand::Write(_)) => unreachable!("writes join the group"),
                    Some(
                        cmd @ (IoCommand::WriteHold { .. }
                        | IoCommand::FlushHold { .. }
                        | IoCommand::PublishHold { .. }
                        | IoCommand::MaybeSeal { .. }
                        | IoCommand::CommitOne { .. }
                        | IoCommand::AbortHold { .. }),
                    ) => {
                        *carried = Some(cmd);
                        failed.is_some()
                    }
                };
                if stop {
                    return Turn::Stopped;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_index_stays_inside_the_ring() {
        let n = 8;
        for id in 0..64u128 {
            let index = shard_index(NodeId::from_raw(id), n);
            assert!(index < n);
            assert_eq!(index, shard_index(NodeId::from_raw(id), n));
        }
    }

    #[test]
    fn a_hold_that_ends_a_write_group_does_not_stop_the_worker() {
        use crate::kind::Kind;
        use crate::{RevisionId, SpaceId};
        let dir = tempfile::tempdir().unwrap();
        // A long group interval so the hold arrives while the write drains.
        let queue = ShardQueue::spawn(
            dir.path(),
            0,
            Vec::new(),
            16,
            Duration::from_millis(200),
            usize::MAX,
            usize::MAX,
            Arc::new(crate::block_cache::BlockCache::new(None)),
        )
        .unwrap();
        let claim = |id: u128| {
            Claim::new(
                NodeId::from_raw(id),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("k"),
            )
        };
        // Queue the write and the hold back to back: the worker usually
        // drains the hold as the barrier that ends the write's group.
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        queue.send(IoCommand::Write(Box::new(claim(1)))).unwrap();
        queue
            .send(IoCommand::WriteHold {
                token: 7,
                claims: vec![claim(2)],
                done: done_tx,
            })
            .unwrap();
        done_rx.recv().unwrap().unwrap();
        queue.publish_held(7).unwrap();
        // The worker is still alive and answers the next command.
        queue.maybe_seal().unwrap();
        let ids: Vec<u128> = queue.snapshot().iter().map(|c| c.id().raw()).collect();
        assert!(ids.contains(&2), "{ids:?}");
    }

    /// A batch flushed to the tail file but not yet published must survive
    /// another commit sealing the tail. Two sessions commit to one shard: the
    /// first has flushed its batch (its commit is between `flush_held` and
    /// `publish_held`) when the second publishes and seals. The seal used to
    /// truncate the tail file, erasing the first batch's bytes, so after the
    /// checkpoint a reopen lost committed claims (found by ifcbench with four
    /// writer sessions).
    #[test]
    fn seal_keeps_a_flushed_unpublished_batch_on_disk() {
        use crate::kind::Kind;
        use crate::{RevisionId, SpaceId};
        let dir = tempfile::tempdir().unwrap();
        let claim = |id: u128| {
            Claim::new(
                NodeId::from_raw(id),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("k"),
            )
        };
        {
            let queue = ShardQueue::spawn(
                dir.path(),
                0,
                Vec::new(),
                16,
                Duration::ZERO,
                2,
                usize::MAX,
                Arc::new(crate::block_cache::BlockCache::new(Some(0))),
            )
            .unwrap();
            // Session A: flushed, not yet published.
            queue.hold_batch(7, vec![claim(100)]).unwrap();
            queue.flush_held(7).unwrap();
            // Session B: flushed, published, and the tail is past the limit.
            queue.hold_batch(8, vec![claim(1), claim(2)]).unwrap();
            queue.flush_held(8).unwrap();
            queue.publish_held(8).unwrap();
            queue.maybe_seal().unwrap();
            // Session A publishes after the seal.
            queue.publish_held(7).unwrap();
            let live: Vec<u128> = queue.snapshot().iter().map(|c| c.id().raw()).collect();
            assert!(live.contains(&100), "{live:?}");
        }
        // Reopen the shard from disk alone.
        let tail = crate::shard_log::load(&shard_path(dir.path(), 0), 0, None)
            .unwrap()
            .claims;
        let queue = ShardQueue::spawn(
            dir.path(),
            0,
            tail,
            16,
            Duration::ZERO,
            usize::MAX,
            usize::MAX,
            Arc::new(crate::block_cache::BlockCache::new(None)),
        )
        .unwrap();
        let mut ids: Vec<u128> = queue.snapshot().iter().map(|c| c.id().raw()).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2, 100]);
    }
}
