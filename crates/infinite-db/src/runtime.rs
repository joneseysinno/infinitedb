//! What several open ledgers can share (D-050-70, SES feedback F-22).
//!
//! By default a database starts threads of its own, about two per CPU, and
//! keeps its own cache. A server with a ledger per company opens many, most
//! of them idle. Opened with one [`EngineRuntime`], they run on its threads
//! and keep their sealed blocks under its one budget, where a busy ledger
//! pushes an idle one's blocks out.

use std::io;
use std::sync::Arc;

use crate::block_cache::{BlockCache, CachePool};
use crate::task_pool::TaskPool;
use crate::write_queue::IoPool;

/// Threads that write commit logs. A write is short and few wait for one.
const LOG_THREADS: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RuntimeOptions {
    /// Threads for shard I/O. Zero means one per available CPU. Half as many
    /// again, at least one, write sealed blocks.
    pub io_threads: usize,
    /// Threads for index derivation. Zero means one per available CPU.
    pub index_threads: usize,
    /// Bytes of decoded sealed blocks all ledgers together keep in memory,
    /// least recently used out first. `None` leaves each ledger to its own
    /// `OpenOptions::block_cache_bytes` or `memory_budget`.
    pub block_cache_bytes: Option<u64>,
}

/// Shared threads and cache. Clones are handles to the same runtime; it
/// stops when the last handle and the last database using it are dropped.
/// Pass one in `OpenOptions::runtime`.
#[derive(Clone)]
pub struct EngineRuntime(Arc<Inner>);

struct Inner {
    io: Arc<IoPool>,
    index: Arc<TaskPool>,
    logs: Arc<TaskPool>,
    cache: Option<Arc<CachePool>>,
}

impl EngineRuntime {
    pub fn new(options: RuntimeOptions) -> io::Result<Self> {
        let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
        let or_cpus = |threads| if threads == 0 { cpus } else { threads };
        Self::with_logs(options, or_cpus(options.index_threads), LOG_THREADS)
    }

    /// The runtime of one database that was given none: a thread for each
    /// incidence partition, one for the rest of the indexes, and one for
    /// its log.
    pub(crate) fn private(io_threads: usize, partitions: usize) -> io::Result<Self> {
        let options = RuntimeOptions {
            io_threads,
            ..RuntimeOptions::default()
        };
        Self::with_logs(options, partitions + 1, 1)
    }

    fn with_logs(options: RuntimeOptions, index: usize, logs: usize) -> io::Result<Self> {
        Ok(Self(Arc::new(Inner {
            io: IoPool::start(options.io_threads)?,
            index: TaskPool::start("index-derive", index)?,
            logs: TaskPool::start("commit-log", logs)?,
            cache: options
                .block_cache_bytes
                .map(|bytes| Arc::new(CachePool::new(bytes))),
        })))
    }

    /// Threads this runtime runs.
    pub fn threads(&self) -> usize {
        self.0.io.threads() + self.0.index.threads() + self.0.logs.threads()
    }

    /// Bytes of decoded blocks held now for all ledgers, when the runtime
    /// has a budget for them.
    pub fn cached_bytes(&self) -> Option<u64> {
        self.0.cache.as_ref().map(|cache| cache.resident())
    }

    pub(crate) fn io(&self) -> &Arc<IoPool> {
        &self.0.io
    }

    pub(crate) fn index(&self) -> &Arc<TaskPool> {
        &self.0.index
    }

    pub(crate) fn logs(&self) -> &Arc<TaskPool> {
        &self.0.logs
    }

    /// The cache for one more database: a share of the runtime's, or one of
    /// its own under `own` bytes.
    pub(crate) fn cache(&self, own: Option<u64>) -> BlockCache {
        match &self.0.cache {
            Some(pool) => BlockCache::in_pool(pool),
            None => BlockCache::new(own),
        }
    }
}

impl std::fmt::Debug for EngineRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineRuntime")
            .field("threads", &self.threads())
            .field("cached_bytes", &self.cached_bytes())
            .finish()
    }
}
