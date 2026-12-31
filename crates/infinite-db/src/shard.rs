//! One id-hash shard: a live tail, sealed blocks, and the published view.
//!
//! Routing stays `hash(NodeId) mod N`. Commands and compaction run on this
//! shard's I/O thread. A full tail is frozen there and written to a block on a
//! [`SealPool`] thread, while commits go on into a new tail (D-050-80).
//! Readers load the published `Arc` and do not take that thread's queue.
//!
//! While a seal is under way the log holds the frozen claims and the new ones.
//! No checkpoint is taken in that time ([`ShardState::sync`] waits), so the
//! session logs hold everything after the freeze and recovery needs no rule
//! for a half-sealed tail.

use crate::sealed::{DbRoot, Root};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, TryRecvError, channel};
use std::time::{Duration, Instant};

use crate::block::SealedBlock;
use crate::block_cache::BlockCache;
use crate::block_codec::{self, ShardBlocks};
use crate::catalog::CompactionPolicy;
use crate::claim::Claim;
use crate::gc;
use crate::ids::NodeId;
use crate::live_tail::LiveTail;
use crate::saved::{self, ShardBase};
use crate::seal_pool::SealPool;
use crate::shard_log::ShardLog;
use crate::shard_view::{RevisionList, ShardView, ShardViewHandle, relocated};

/// `sync_all` calls from [`ShardState::flush_held`]. Test-only.
#[doc(hidden)]
pub static TEST_SHARD_FLUSH_FSYNC_COUNT: AtomicU64 = AtomicU64::new(0);

pub struct ShardState {
    root: DbRoot,
    shard: u16,
    blocks: Vec<SealedBlock>,
    tail: LiveTail,
    next_local: u64,
    view: Arc<ShardViewHandle>,
    seal_claims: usize,
    seal_bytes: usize,
    held: std::collections::BTreeMap<u64, HeldBatch>,
    /// A block is durable at once, so under a durability window every log
    /// group it may hold is flushed first (D-050-52).
    window: Option<Arc<crate::durability::DurabilityWindow>>,
    cache: Arc<BlockCache>,
    /// A failed seal is not tried again by a commit before this.
    retry_seal: Option<Instant>,
    sealer: Option<Sealer>,
    in_flight: Option<InFlight>,
    /// A background seal's failure, for the next caller that can report it.
    seal_error: Option<io::Error>,
    /// Whether a seal is in flight, for the threads outside.
    sealing: Arc<AtomicBool>,
    /// Set while a checkpoint waits for the seals to finish: start no more.
    pause: Arc<AtomicBool>,
}

/// Where a full tail is written, and how to run the shard once it is.
#[derive(Clone)]
pub(crate) struct Sealer {
    pub pool: Arc<SealPool>,
    pub wake: Arc<dyn Fn() + Send + Sync>,
    pub sealing: Arc<AtomicBool>,
    pub pause: Arc<AtomicBool>,
}

struct InFlight {
    done: Receiver<io::Result<SealedTail>>,
    /// The answer, once it has come.
    outcome: Option<io::Result<SealedTail>>,
}

/// A frozen tail that is a durable block now.
struct SealedTail {
    block: SealedBlock,
    revisions: imbl::OrdMap<NodeId, RevisionList>,
}

/// A tail this many times past its limits makes commits wait for the seal
/// before it, so writers cannot outrun the disk without bound.
const OVERFULL: usize = 4;

/// Commits past a failed seal wait this long before they try another.
const SEAL_RETRY: Duration = Duration::from_secs(1);

struct HeldBatch {
    claims: Vec<Claim>,
    flushed: bool,
}

impl ShardState {
    /// The shard over `loaded`, its blocks, and `tail`. A claim of the tail
    /// that a block holds is dropped.
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        root: &(impl Root + ?Sized),
        shard: u16,
        loaded: ShardBlocks,
        mut tail: Vec<Claim>,
        view: Arc<ShardViewHandle>,
        seal_claims: usize,
        seal_bytes: usize,
        cache: Arc<BlockCache>,
    ) -> io::Result<Self> {
        let keys = tail.iter().map(Claim::residence_key).collect();
        let sealed = loaded.sealed_among(&keys);
        if !sealed.is_empty() {
            tail.retain(|claim| !sealed.contains(&claim.residence_key()));
        }
        let ShardBlocks {
            blocks,
            files,
            rows,
            newest_local,
            saved,
            ..
        } = loaded;
        let tail = LiveTail::from_claims(tail);
        // Past every block file, readable or quarantined (M6).
        let next_local = newest_local.unwrap_or(0).saturating_add(1);
        let mut state = Self {
            root: DbRoot::of(root),
            shard,
            blocks,
            tail,
            next_local,
            view,
            seal_claims: seal_claims.max(1),
            seal_bytes: seal_bytes.max(1),
            held: std::collections::BTreeMap::new(),
            window: None,
            cache,
            retry_seal: None,
            sealer: None,
            in_flight: None,
            seal_error: None,
            sealing: Arc::default(),
            pause: Arc::default(),
        };
        state
            .view
            .publish_rows(&state.blocks, rows, saved, state.tail.claims());
        // Every block came from its file, so each is durable: from here its
        // claims may leave memory (D-050-51).
        for (block, (path, layout)) in state.blocks.iter().zip(files) {
            block.make_evictable(path, layout, &state.cache);
        }
        state.rebase();
        Ok(state)
    }

    /// Give every block that lacks one its catalogue, and answer from those
    /// from here on (D-050-88). If one cannot be written the rows stay in
    /// memory, as they are without the option.
    fn rebase(&mut self) {
        let view = self.view.load();
        if !self.view.config().catalogue() || view.base().is_some() || self.blocks.is_empty() {
            return;
        }
        for block in &self.blocks {
            if saved::is_written(&self.root, block.id(), &self.cache) {
                continue;
            }
            if !saved::write(&self.root, block, |id| view.history(id)).is_ok_and(|done| done) {
                return;
            }
        }
        let locals: Vec<u64> = self.blocks.iter().map(|block| block.id().local).collect();
        if let Some(opened) = ShardBase::open(
            &self.root,
            self.shard,
            &locals,
            &self.cache,
            self.view.config().order(),
        ) {
            self.blocks = opened.blocks;
            let base = Some(Arc::new(opened.base));
            self.view
                .publish_rows(&self.blocks, Vec::new(), base, self.tail.claims());
        }
    }

    pub fn push_all(&mut self, claims: Vec<Claim>) {
        if claims.is_empty() {
            return;
        }
        self.tail.extend(claims.clone());
        self.view.append_segment(claims);
    }

    pub fn hold(&mut self, token: u64, claims: Vec<Claim>) {
        self.held.insert(
            token,
            HeldBatch {
                claims,
                flushed: false,
            },
        );
    }

    pub fn flush_held(&mut self, token: u64, log: &mut ShardLog, sync: bool) -> io::Result<()> {
        let Some(batch) = self.held.get_mut(&token) else {
            return Ok(());
        };
        if batch.flushed {
            return Ok(());
        }
        log.append(&batch.claims)?;
        if sync {
            TEST_SHARD_FLUSH_FSYNC_COUNT.fetch_add(1, Ordering::SeqCst);
            log.sync()?;
        }
        batch.flushed = true;
        Ok(())
    }

    pub fn publish_held(&mut self, token: u64) {
        if let Some(batch) = self.held.remove(&token) {
            self.push_all(batch.claims);
        }
    }

    /// Drop a held batch without publishing it. Flushed bytes stay on the
    /// tail: the intent is durable through its retained WAL, and reopen
    /// admits it once (recovery dedups the tail against the WAL replay).
    pub fn abort_held(&mut self, token: u64) {
        self.held.remove(&token);
    }

    pub fn set_window(&mut self, window: Option<Arc<crate::durability::DurabilityWindow>>) {
        self.window = window;
    }

    /// Seal on `sealer`'s threads from here on.
    pub(crate) fn set_sealer(&mut self, sealer: Sealer) {
        self.sealing = Arc::clone(&sealer.sealing);
        self.pause = Arc::clone(&sealer.pause);
        self.sealer = Some(sealer);
    }

    fn should_seal(&self) -> bool {
        self.in_flight.is_none()
            && self.tail.should_seal(self.seal_claims, self.seal_bytes)
            && self.retry_seal.is_none_or(|at| Instant::now() >= at)
            && (!self.pause.load(Ordering::SeqCst) || self.overfull())
    }

    fn overfull(&self) -> bool {
        self.tail.should_seal(
            self.seal_claims.saturating_mul(OVERFULL),
            self.seal_bytes.saturating_mul(OVERFULL),
        )
    }

    /// Whether commits should wait for the seal under way.
    pub(crate) fn must_wait(&self) -> bool {
        self.in_flight.is_some() && self.overfull()
    }

    /// Start a seal if the tail is past its limits. Returns the failure of
    /// one before it, if nobody has heard of it yet.
    pub(crate) fn maybe_seal(&mut self, log: &mut ShardLog) -> io::Result<()> {
        if self.should_seal() {
            match self.sealer.clone() {
                Some(sealer) => {
                    // Say so before looking at `pause` again: a checkpoint
                    // pauses and then looks for seals, so one of the two
                    // sees the other.
                    self.sealing.store(true, Ordering::SeqCst);
                    if self.should_seal() {
                        self.start_seal(&sealer);
                    } else {
                        self.sealing.store(false, Ordering::SeqCst);
                    }
                }
                None => self.seal(log)?,
            }
        }
        self.seal_error.take().map_or(Ok(()), Err)
    }

    fn start_seal(&mut self, sealer: &Sealer) {
        let claims = self.tail.take();
        let frozen = self.view.freeze_tail();
        let job = SealJob {
            root: self.root.clone(),
            shard: self.shard,
            local: self.take_local(),
            window: self.window.clone(),
            cache: Arc::clone(&self.cache),
            frozen,
            claims,
            catalogue: self.view.config().catalogue(),
        };
        let (tx, done) = channel();
        self.in_flight = Some(InFlight {
            done,
            outcome: None,
        });
        self.sealing.store(true, Ordering::SeqCst);
        let wake = Arc::clone(&sealer.wake);
        sealer.pool.submit(move || {
            let _ = tx.send(job.run());
            wake();
        });
    }

    /// The number is spent even if the write fails: the file may exist.
    fn take_local(&mut self) -> u64 {
        let local = self.next_local;
        self.next_local = local.saturating_add(1);
        local
    }

    /// Whether a seal finished and [`Self::settle`] will not block.
    pub(crate) fn seal_ready(&mut self) -> bool {
        let Some(running) = &mut self.in_flight else {
            return false;
        };
        if running.outcome.is_none() {
            running.outcome = match running.done.try_recv() {
                Ok(outcome) => Some(outcome),
                Err(TryRecvError::Empty) => None,
                Err(TryRecvError::Disconnected) => Some(Err(seal_stopped())),
            };
        }
        running.outcome.is_some()
    }

    /// Finish the seal under way, if there is one, waiting for its block. On
    /// a failure the frozen claims are back in the tail, and the log never
    /// let go of them (D-050-74).
    pub(crate) fn settle(&mut self, log: &mut ShardLog) {
        let Some(running) = self.in_flight.take() else {
            return;
        };
        let outcome = running
            .outcome
            .unwrap_or_else(|| running.done.recv().unwrap_or_else(|_| Err(seal_stopped())));
        let result = match outcome {
            Ok(sealed) => self.adopt(sealed, log),
            Err(err) => {
                let mut claims = self.view.thaw_tail();
                claims.extend(self.tail.take());
                self.tail = LiveTail::from_claims(claims);
                self.retry_seal = Some(Instant::now() + SEAL_RETRY);
                Err(err)
            }
        };
        if let Err(err) = result {
            self.seal_error = Some(err);
        }
        self.sealing.store(false, Ordering::SeqCst);
    }

    /// Publish a block and drop from the log what it holds.
    fn adopt(&mut self, sealed: SealedTail, log: &mut ShardLog) -> io::Result<()> {
        self.retry_seal = None;
        self.blocks.push(sealed.block);
        let old = self
            .view
            .publish_sealed(&self.blocks, sealed.revisions, self.tail.claims());
        if let Some(sealer) = &self.sealer {
            // Freeing the replaced maps takes as long as building them.
            sealer.pool.submit(move || drop(old));
        }
        // A batch another commit has flushed but not yet published is not in
        // the block either. If this fails the log only holds too much, and
        // open drops what a block has.
        let left: Vec<Claim> = self
            .tail
            .claims()
            .iter()
            .chain(
                self.held
                    .values()
                    .filter(|batch| batch.flushed)
                    .flat_map(|batch| &batch.claims),
            )
            .cloned()
            .collect();
        log.replace(&left)
    }

    /// Move the whole tail into a block before returning. On an error every
    /// claim is still in the tail and its log, or in a block that is durable
    /// (D-050-74).
    pub fn seal(&mut self, log: &mut ShardLog) -> io::Result<()> {
        self.settle(log);
        self.seal_error = None;
        if self.tail.is_empty() {
            return Ok(());
        }
        let claims = self.tail.take();
        let job = SealJob {
            root: self.root.clone(),
            shard: self.shard,
            local: self.take_local(),
            window: self.window.clone(),
            cache: Arc::clone(&self.cache),
            frozen: self.view.freeze_tail(),
            claims,
            catalogue: self.view.config().catalogue(),
        };
        let (tx, done) = channel();
        let _ = tx.send(job.run());
        self.in_flight = Some(InFlight {
            done,
            outcome: None,
        });
        self.settle(log);
        self.seal_error.take().map_or(Ok(()), Err)
    }

    /// Fsync the log for a checkpoint: its length and the next block number.
    ///
    /// Waits for a seal under way. The length recorded here covers claims
    /// whose session logs the checkpoint then drops, and adopting a block
    /// afterwards would shorten the log below it.
    pub fn sync(&mut self, log: &mut ShardLog) -> io::Result<(u64, u64)> {
        self.settle(log);
        if log.is_lost() {
            // A block holds the tail anew, and the log starts over after it.
            // The session logs stay until that has worked (D-050-98).
            self.seal(log)?;
        }
        log.sync()?;
        Ok((log.len()?, self.next_local))
    }

    /// Rebuild the published tag index and scope sets under the current filters (D-050-56).
    /// Publish maps built off this thread (D-050-57).
    pub fn install(
        &mut self,
        prepared: crate::shard_view::PreparedIndex,
    ) -> Vec<Arc<crate::shard_view::ShardView>> {
        self.view.install(prepared)
    }

    pub fn reindex(&mut self) {
        self.view.reindex();
    }

    pub fn compact(&mut self, policy: CompactionPolicy, log: &mut ShardLog) -> io::Result<()> {
        self.seal(log)?;
        let rewritten = crate::compaction::rewrite(
            &self.blocks,
            policy,
            self.shard,
            &mut self.next_local,
            self.seal_claims,
        );
        let mut paths = Vec::with_capacity(rewritten.blocks.len());
        for block in &rewritten.blocks {
            let path = block_codec::block_path(&self.root, block.id());
            let layout = block_codec::write_block_in(&self.root, block)?;
            paths.push((path, layout));
        }
        // A view loaded before this compaction still names the old blocks.
        // Pin them before their files go, so it keeps reading them; the
        // memory is freed when the last such view is dropped (D-050-51).
        for old in &self.blocks {
            old.pin();
        }
        gc::remove_blocks(&self.root, &rewritten.dropped)?;
        self.blocks = rewritten.blocks;
        self.publish();
        for (block, (path, layout)) in self.blocks.iter().zip(paths) {
            block.make_evictable(path, layout, &self.cache);
        }
        self.rebase();
        Ok(())
    }

    fn publish(&self) {
        self.view.publish_full(&self.blocks, self.tail.claims());
    }
}

/// Everything a seal needs, so that it can run on any thread.
struct SealJob {
    root: DbRoot,
    shard: u16,
    local: u64,
    window: Option<Arc<crate::durability::DurabilityWindow>>,
    cache: Arc<BlockCache>,
    /// The view whose tail is `claims`.
    frozen: Arc<ShardView>,
    claims: Vec<Claim>,
    catalogue: bool,
}

impl SealJob {
    fn run(self) -> io::Result<SealedTail> {
        if let Some(window) = &self.window {
            window.flush()?;
        }
        let block = SealedBlock::seal(self.shard, self.local, self.claims);
        let layout = block_codec::write_block_in(&self.root, &block)?;
        let revisions = relocated(&self.frozen, block.decoded().claims(), self.local);
        // Synced, renamed and the directory synced: the block is durable,
        // so its decoded claims may now leave memory (D-050-51).
        let path = block_codec::block_path(&self.root, block.id());
        block.make_evictable(path, layout, &self.cache);
        if self.catalogue {
            // The next open makes one that is missing, so a failure here
            // only costs that open its speed (D-050-88).
            let _ = saved::write(&self.root, &block, |id| {
                revisions.get(&id).map(std::borrow::Cow::Borrowed)
            });
        }
        Ok(SealedTail { block, revisions })
    }
}

fn seal_stopped() -> io::Error {
    io::Error::other("the seal stopped before its block was written")
}
