//! One bounded queue and one I/O thread per id-hash shard.
//!
//! Routing is `hash(NodeId) mod N`. The thread owns the shard's tail file and
//! its sealed blocks. Writers only send on this shard's channel. Readers load
//! the published view and do not take the queue.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::claim::Claim;
use crate::claim_codec::{decode_claim, encode_claim};
use crate::group_commit::{
    CommitOneResult, IoCommand, MAX_GROUP_BYTES, MAX_GROUP_FRAMES, drain_write_group,
};
use crate::ids::NodeId;
use crate::lock_audit::{LockSite, note_lock, unwrap_lock};
use crate::shard::ShardState;
use crate::shard_view::{ShardViewHandle, claims_for};

pub(crate) const SHARD_MAGIC: &[u8; 8] = b"IDB_SHRD";

/// `NodeId` bytes mixed into a shard slot. Stable for a given `n`.
pub fn shard_index(id: NodeId, shard_count: usize) -> usize {
    debug_assert!(shard_count > 0);
    let mixed = id.raw().wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (mixed as usize) % shard_count
}

pub(crate) fn shard_path(root: &Path, index: usize) -> PathBuf {
    root.join("shards").join(format!("{index}.log"))
}

/// Decode shard records until the first incomplete, empty, or undecodable
/// record. A stop at or past `synced_len` (or with no checkpoint) is a torn
/// tail. A stop below `synced_len` is corruption.
pub(crate) fn load_shard_tolerant(
    path: &Path,
    index: u16,
    synced_len: Option<u64>,
) -> io::Result<(Vec<Claim>, u64)> {
    if !path.exists() {
        return Ok((Vec::new(), 0));
    }
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    if file_len == 0 {
        return finish_shard_load(index, synced_len, Vec::new(), 0);
    }
    let mut magic = [0u8; 8];
    if file.read_exact(&mut magic).is_err() || &magic != SHARD_MAGIC {
        if file_len < 8 {
            return finish_shard_load(index, synced_len, Vec::new(), 0);
        }
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "shard log magic mismatch",
        ));
    }
    let mut out = Vec::new();
    let mut offset = 8u64;
    loop {
        let record_start = offset;
        let mut len_buf = [0u8; 4];
        match file.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                return finish_shard_load(index, synced_len, out, record_start);
            }
            Err(err) => return Err(err),
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        // Bound the length by the bytes left before allocating for it (M6).
        if len == 0 || len as u64 > file_len.saturating_sub(record_start + 4) {
            return finish_shard_load(index, synced_len, out, record_start);
        }
        let mut buf = vec![0u8; len];
        if file.read_exact(&mut buf).is_err() {
            return finish_shard_load(index, synced_len, out, record_start);
        }
        match decode_claim(&buf) {
            Ok(claim) => {
                out.push(claim);
                offset = record_start + 4 + len as u64;
            }
            Err(_) => {
                return finish_shard_load(index, synced_len, out, record_start);
            }
        }
    }
}

fn finish_shard_load(
    index: u16,
    synced_len: Option<u64>,
    claims: Vec<Claim>,
    stop: u64,
) -> io::Result<(Vec<Claim>, u64)> {
    if let Some(floor) = synced_len {
        if stop < floor {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("shard {index} corrupt below its checkpointed length"),
            ));
        }
    }
    Ok((claims, stop))
}

pub(crate) fn truncate_shard(path: &Path, len: u64) -> io::Result<()> {
    if !path.exists() {
        return Ok(());
    }
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_all()?;
    Ok(())
}

pub(crate) fn append_claims(path: &Path, claims: &[Claim]) -> io::Result<()> {
    if claims.is_empty() {
        return Ok(());
    }
    let (mut file, created) = crate::fsio::open_or_create(path)?;
    if file.metadata()?.len() == 0 {
        file.write_all(SHARD_MAGIC)?;
    }
    if created {
        crate::fsio::sync_parent(path)?;
    }
    file.seek(SeekFrom::End(0))?;
    for claim in claims {
        write_claim(&mut file, claim)?;
    }
    file.sync_all()?;
    Ok(())
}

fn write_claim(file: &mut File, claim: &Claim) -> io::Result<()> {
    let bytes = encode_claim(claim);
    let len = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "claim encoding exceeds u32"))?;
    file.write_all(&len.to_le_bytes())?;
    file.write_all(&bytes)?;
    Ok(())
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
    file: File,
    interval: Duration,
    carried: Option<IoCommand>,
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
    scheduled: std::sync::atomic::AtomicBool,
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
    ready: Mutex<Ready>,
    wake: std::sync::Condvar,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl IoPool {
    /// `threads` workers; zero means one per available CPU.
    pub fn start(threads: usize) -> io::Result<Arc<Self>> {
        let threads = match threads {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get()),
            n => n,
        };
        let pool = Arc::new(Self {
            ready: Mutex::new(Ready::default()),
            wake: std::sync::Condvar::new(),
            threads: Mutex::new(Vec::new()),
        });
        for n in 0..threads {
            let pool_for = Arc::clone(&pool);
            let handle = std::thread::Builder::new()
                .name(format!("shard-io-{n}"))
                .spawn(move || pool_for.run())?;
            unwrap_lock(&pool.threads).push(handle);
        }
        Ok(pool)
    }

    pub fn threads(&self) -> usize {
        unwrap_lock(&self.threads).len()
    }

    fn schedule(&self, slot: &Arc<Slot>) {
        if !slot
            .scheduled
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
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
                    slot.scheduled
                        .store(false, std::sync::atomic::Ordering::SeqCst);
                    // A command sent after the queue looked empty but before
                    // the flag cleared found it set and did not schedule:
                    // look once more, and keep what arrived for the next turn.
                    let arrived = {
                        let mut actor = unwrap_lock(&slot.actor);
                        match actor.as_mut() {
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
        unwrap_lock(&self.ready).closed = true;
        self.wake.notify_all();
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

    /// [`Self::spawn_with`], run by `pool`'s threads (D-050-55).
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_in(
        pool: &Arc<IoPool>,
        root: &Path,
        index: usize,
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
        let (mut file, created) = crate::fsio::open_or_create(&path)?;
        if file.metadata()?.len() == 0 {
            file.write_all(SHARD_MAGIC)?;
            file.sync_all()?;
        }
        if created {
            crate::fsio::sync_parent(&path)?;
        }
        file.seek(SeekFrom::End(0))?;
        let view = Arc::new(ShardViewHandle::with_filters(filters));
        let mut state = ShardState::open(
            root,
            index as u16,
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
            actor: Mutex::new(Some(Actor {
                rx,
                state,
                file,
                interval,
                carried: None,
            })),
            scheduled: std::sync::atomic::AtomicBool::new(false),
            stopped: Mutex::new(Some(stopped_tx)),
        });
        Ok(Arc::new(Self {
            tx,
            view,
            slot,
            pool: Arc::clone(pool),
            stopped: Mutex::new(Some(stopped_rx)),
        }))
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
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        self.send(IoCommand::Sync { done: done_tx })
            .map_err(|_| broken())?;
        done_rx.recv().map_err(|_| broken())?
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
        self.pool.schedule(&self.slot);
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
    let Actor {
        rx,
        state,
        file,
        interval,
        carried,
    } = actor;
    let interval = *interval;
    let mut done_count = 0usize;
    loop {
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
                let _ = done.send(state.flush_held(token, file, sync));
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
                let result = if state.should_seal() {
                    state.seal(file)
                } else {
                    Ok(())
                };
                let _ = done.send(result);
                continue;
            }
            IoCommand::CommitOne {
                token,
                claims,
                sync,
                done,
            } => {
                state.hold(token, claims);
                let published = state.flush_held(token, file, sync);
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
                let seal_error = if state.should_seal() {
                    state.seal(file).err()
                } else {
                    None
                };
                let _ = done.send(CommitOneResult {
                    published,
                    seal_error,
                });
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
                    if let Err(err) = write_claim(file, &claim) {
                        failed = Some(err);
                        break;
                    }
                    accepted.push(claim);
                }
                if !accepted.is_empty() {
                    state.push_all(accepted);
                }
                if failed.is_none() && state.should_seal() {
                    if let Err(err) = state.seal(file) {
                        failed = Some(err);
                    }
                }
                let stop = match barrier {
                    Some(IoCommand::Sync { done }) => {
                        let result = match failed.take() {
                            Some(err) => Err(err),
                            None => file
                                .sync_all()
                                .and_then(|()| file.seek(SeekFrom::End(0)))
                                .map(|len| (len, state.next_block())),
                        };
                        let _ = done.send(result);
                        false
                    }
                    Some(IoCommand::Seal { done }) => {
                        let result = match failed.take() {
                            Some(err) => Err(err),
                            None => state.seal(file),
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
                            None => state.compact(policy, file),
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
        let (tail, _) = load_shard_tolerant(&shard_path(dir.path(), 0), 0, None).unwrap();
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
