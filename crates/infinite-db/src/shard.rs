//! One id-hash shard: a live tail, sealed blocks, and the published view.
//!
//! Routing stays `hash(NodeId) mod N`. Seal and compaction run on this shard's
//! I/O thread. Readers load the published `Arc` and do not take that thread's
//! queue.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::block::SealedBlock;
use crate::block_cache::BlockCache;
use crate::block_codec::{self, load_shard_blocks};
use crate::catalog::CompactionPolicy;
use crate::claim::Claim;
use crate::gc;
use crate::live_tail::LiveTail;
use crate::shard_log::ShardLog;
use crate::shard_view::ShardViewHandle;

/// `sync_all` calls from [`ShardState::flush_held`]. Test-only.
#[doc(hidden)]
pub static TEST_SHARD_FLUSH_FSYNC_COUNT: AtomicU64 = AtomicU64::new(0);

pub struct ShardState {
    root: PathBuf,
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
    /// The log lost records the tail or a held batch still has: a seal
    /// cleared it and could not write them back. [`Self::sync`] repairs it
    /// before a checkpoint may count on it.
    log_behind: bool,
}

/// Commits past a failed seal wait this long before they try another.
const SEAL_RETRY: Duration = Duration::from_secs(1);

struct HeldBatch {
    claims: Vec<Claim>,
    flushed: bool,
}

impl ShardState {
    pub fn open(
        root: &Path,
        shard: u16,
        tail: Vec<Claim>,
        view: Arc<ShardViewHandle>,
        seal_claims: usize,
        seal_bytes: usize,
        cache: Arc<BlockCache>,
    ) -> io::Result<Self> {
        let loaded = load_shard_blocks(root, shard)?;
        let newest_local = loaded.newest_local;
        let blocks = loaded.blocks;
        let present: std::collections::HashSet<_> = blocks
            .iter()
            .flat_map(|block| {
                block
                    .decoded()
                    .claims()
                    .iter()
                    .map(Claim::residence_key)
                    .collect::<Vec<_>>()
            })
            .collect();
        let tail = LiveTail::from_claims(
            tail.into_iter()
                .filter(|claim| !present.contains(&claim.residence_key()))
                .collect(),
        );
        // Past every block file, readable or quarantined (M6).
        let next_local = newest_local.unwrap_or(0).saturating_add(1);
        let state = Self {
            root: root.to_path_buf(),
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
            log_behind: false,
        };
        state.publish();
        // Every block came from its file, so each is durable: from here its
        // claims may leave memory (D-050-51).
        for (block, (path, layout)) in state.blocks.iter().zip(loaded.files) {
            block.make_evictable(path, layout, &state.cache);
        }
        Ok(state)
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

    fn flush_window(&self) -> io::Result<()> {
        match &self.window {
            Some(window) => window.flush(),
            None => Ok(()),
        }
    }

    pub fn should_seal(&self) -> bool {
        self.tail.should_seal(self.seal_claims, self.seal_bytes)
            && self.retry_seal.is_none_or(|at| Instant::now() >= at)
    }

    /// Move the tail into a block. On an error every claim is still in the
    /// tail and its log, or in a block that is durable (D-050-74).
    pub fn seal(&mut self, log: &mut ShardLog) -> io::Result<()> {
        if self.tail.is_empty() {
            return Ok(());
        }
        let sealed = self.write_tail_block();
        self.retry_seal = sealed.is_err().then(|| Instant::now() + SEAL_RETRY);
        sealed?;
        // A batch another commit has flushed but not yet published lived on
        // the bytes just truncated, and it is not in the block: the block
        // holds published claims only. Write it back, or a checkpoint after
        // its publish records it as resident in a file that lost it.
        self.log_behind |= self.held.values().any(|batch| batch.flushed);
        log.clear()?;
        self.catch_up(log)
    }

    fn write_tail_block(&mut self) -> io::Result<()> {
        self.flush_window()?;
        let block = SealedBlock::seal(self.shard, self.next_local, self.tail.take());
        // The number is spent even if the write fails: the file may exist.
        self.next_local = self.next_local.saturating_add(1);
        let path = block_codec::block_path(&self.root, block.id());
        let layout = match block_codec::write_block_in(&self.root, &block) {
            Ok(layout) => layout,
            Err(err) => {
                self.tail = LiveTail::from_claims(block.decoded().claims().to_vec());
                return Err(err);
            }
        };
        self.blocks.push(block.clone());
        self.view.publish_sealed(&self.blocks, &block);
        // Synced, renamed and the directory synced: the block is durable,
        // so its decoded claims may now leave memory (D-050-51).
        block.make_evictable(path, layout, &self.cache);
        Ok(())
    }

    /// Write back what a seal cleared from the log and no block holds.
    fn catch_up(&mut self, log: &mut ShardLog) -> io::Result<()> {
        if !self.log_behind {
            return Ok(());
        }
        // Records the log still has are written twice; open keeps one.
        let missing: Vec<Claim> = self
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
        log.append(&missing)?;
        log.sync()?;
        self.log_behind = false;
        Ok(())
    }

    /// Fsync the log for a checkpoint: its length and the next block number.
    pub fn sync(&mut self, log: &mut ShardLog) -> io::Result<(u64, u64)> {
        self.catch_up(log)?;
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
        Ok(())
    }

    fn publish(&self) {
        self.view.publish_full(&self.blocks, self.tail.claims());
    }
}
