//! The claim write path.
//!
//! `assert_claim` validates against one catalog snapshot, appends the writer's
//! session WAL, and stops. `commit_session_intent` publishes to `hash(id) mod N`
//! and to no other shard. Nothing on this path takes a lock shared with writers
//! of unrelated ids.

use crate::sealed::{DbRoot, Root};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crate::lock_audit::{LockSite, note_lock, unwrap_lock, unwrap_read, unwrap_write};

use std::time::Duration;

use crate::backup::BackupReport;
use crate::catalog::{CompactionPolicy, ScopeCatalog};
use crate::claim::Claim;
use crate::claim_order::ClaimOrder;
use crate::collision::{self, IntentCommitOutcome};
use crate::commit_log::{CommitLog, CommitRecord};
use crate::engine_error::EngineError;
use crate::error_record::{ERROR_SCOPE, OperationErrorRecord};
use crate::error_record_codec::{decode_error_record, encode_error_record};
use crate::folder_lock::FolderLock;
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::index::Indexes;
use crate::intent::IntentOperationKind;
use crate::io_thread::{IoStats, IoThreadConfig};
use crate::kind::{Kind, SystemKind, SystemKindNames};
use crate::open::{self, OpenOptions};
use crate::replication_gate::ReplicationGatePolicy;
use crate::routing::Router;
use crate::scope_commit::{ScopeCommit, ScopeCommits};
use crate::sealed_cut::{ReadView, SealedCut};
use crate::session::{DurableIntent, SessionWatermarks, VersionVector, WriteSession};
use crate::session_wal_store::SessionWalStore;
use crate::shard_view::{TagIndexKey, claim_at, claims_at, latest_admitted_meta, latest_claim};
use crate::snapshot::Snapshot;
use crate::snapshot_store;
use crate::tags::TagId;
use crate::timed_fast_path::{SessionWriteStats, TimedFastPathPolicy, select_medium};
use crate::validate::validate_claim;
use crate::watermark::RevisionRange;
use crate::write_queue::ShardQueue;

pub struct Database {
    pub(crate) root: DbRoot,
    catalog: ScopeCatalog,
    pub(crate) watermarks: Arc<SessionWatermarks>,
    store: Arc<SessionWalStore>,
    /// Which shard holds an id (D-050-48). `shards[i]` is `router.leaves()[i]`.
    /// Router and shard queues, swapped together by an online split
    /// (D-050-53). Load it once per operation.
    layout: Arc<arc_swap::ArcSwap<Layout>>,
    pub(crate) branches: crate::branch_overlay::BranchStore,
    pub(crate) indexes: Indexes,
    io: IoThreadConfig,
    fast_path: TimedFastPathPolicy,
    stats: SessionWriteStats,
    next_snapshot: AtomicU64,
    fail_sync: Arc<AtomicBool>,
    fail_shard_hold: Arc<AtomicBool>,
    /// Blocks open could not read, left on disk (M6).
    quarantined_blocks: Vec<(crate::block::BlockId, String)>,
    block_cache: Arc<crate::block_cache::BlockCache>,
    fail_checkpoint: Arc<AtomicBool>,
    fail_next_checkpoint: Arc<AtomicBool>,
    last_checkpoint_error: Mutex<Option<String>>,
    rewrite_commits: AtomicBool,
    next_hold: AtomicU64,
    pub(crate) commits: CommitLog,
    next_commit_seq: AtomicU64,
    #[cfg(feature = "server")]
    pub(crate) queued_ids: Arc<crate::server::QueuedIds>,
    since_checkpoint: AtomicU64,
    /// A checkpoint that a commit count triggered is waiting or running.
    checkpointing: AtomicBool,
    /// The newest stamp any commit in this process has published, packed.
    /// A session opened later starts its clock past it (D-050-50).
    /// Last commit per scope. Readers load it without a lock.
    scope_commits: arc_swap::ArcSwap<ScopeCommits>,
    /// Held while a commit takes its vector, queues its record and updates
    /// `scope_commits`, so the three agree on the order of commits
    /// (D-050-64). Never held across a file write.
    pub(crate) commit_order: Mutex<()>,
    /// Durability window (D-050-52); `None` syncs every commit's log.
    window: Option<Arc<crate::durability::DurabilityWindow>>,
    checkpoint_commits: u64,
    /// Adaptive checkpoint pacing (D-050-49): how long the last checkpoint
    /// took, and when it ended, in nanoseconds since `opened`.
    checkpoint_pacing: Option<f64>,
    opened: std::time::Instant,
    last_checkpoint_cost_ns: AtomicU64,
    last_checkpoint_end_ns: AtomicU64,
    capacity_bytes: Option<u64>,
    replication: ReplicationGatePolicy,
    /// Embedded commits hold this shared from WAL append through publish and
    /// commit-log append. A checkpoint holds it exclusive, so every commit it
    /// truncates the WAL of is already in the shard tails it fsynced (D-050-25).
    ///
    /// Lock order is gate → session writer mutex everywhere: checkpoint takes
    /// the gate then each writer in `truncate_live_wals`; commit takes the
    /// gate then its own writer. `assert_claim` takes only the writer mutex.
    pub(crate) commit_gate: Arc<RwLock<()>>,
    /// Seal and compact share it; an online split takes it exclusive, so
    /// neither runs on a shard the split is retiring (D-050-53).
    split_gate: RwLock<()>,
    /// `merge_claims` holds it from the twin check through publish, so two
    /// imports cannot both admit a different claim under one key (CF1).
    pub(crate) import_gate: Mutex<()>,
    /// The database is marked format 8 (D-050-62).
    v3_marked: AtomicBool,
    /// This database's replica id and its foreign-writer map, loaded at
    /// first use (CF2, D-050-62).
    pub(crate) replica: Mutex<Option<crate::replica::ReplicaId>>,
    pub(crate) writers: Mutex<crate::writer_map::WriterMap>,
    /// Which revision of an id is its latest (D-050-93).
    pub(crate) claim_order: ClaimOrder,
    /// The threads every shard's I/O runs on (D-050-55).
    io_pool: Arc<crate::write_queue::IoPool>,
    /// `OpenOptions::memory_budget` (D-050-55); sizes ingest's claims in flight.
    pub(crate) memory_budget: Option<u64>,
    /// What the live index recipes ask for (D-050-56): the declared plan.
    /// The indexes reach it when `plan_status` says so.
    pub(crate) index_plan: Arc<arc_swap::ArcSwap<crate::index_recipe::IndexPlan>>,
    /// `OpenOptions::reverse_index`: the reverse policy while no recipe is live.
    pub(crate) undeclared_reverse: crate::options::ReverseIndex,
    /// Which tags and scopes every shard indexes; shared with the shards.
    pub(crate) view_filters: crate::shard_view::ViewFilters,
    /// Latest revision of every index recipe id, tombstones included, so a
    /// plan change needs no scan of the ledger.
    pub(crate) recipes: Arc<Mutex<BTreeMap<NodeId, Claim>>>,
    /// A published batch held an index recipe: hand the plan to the worker
    /// when the commit returns.
    pub(crate) plan_dirty: AtomicBool,
    /// Declared and built plan generations (D-050-57).
    pub(crate) plan_status: Arc<PlanStatus>,
    /// The thread that settles plan changes in the background, and the
    /// channel that wakes it.
    plan_worker: Mutex<Option<(std::sync::mpsc::Sender<u64>, std::thread::JoinHandle<()>)>>,
    /// A commit that spans shards publishes its shard views while holding
    /// this exclusive; [`Database::live_view`] loads every shard view while
    /// holding it shared. A reader of more than one shard then sees all of
    /// an intent or none of it (D-050-21, audit C3). A one-shard publish is
    /// one pointer swap and does not take it, so writers of unrelated ids in
    /// one shard each still take no shared lock (INV-WRITE-LOCAL). The
    /// exclusive section is only the in-memory publish: tail writes happen
    /// before it and seals after it.
    publish_gate: RwLock<()>,
    commit_stage_hook: Mutex<Option<CommitStageHook>>,
    /// Last, so that the folder is free only once everything that writes to
    /// it has stopped (D-050-94).
    #[allow(dead_code)] // It is there to be dropped.
    folder_lock: Arc<FolderLock>,
}

type CommitStageHook = Arc<dyn Fn(CommitStage) + Send + Sync>;

/// Test-only commit stages for deterministic checkpoint interleaving.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitStage {
    AfterWalSync,
    AfterPublish,
    AfterRecordCommit,
}

pub struct ReadTxn<'a> {
    db: &'a Database,
    vector: VersionVector,
}

impl Database {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, EngineError> {
        Self::open_with(path, OpenOptions::default())
    }

    /// Open the database at `path`, or create it. One that is open already,
    /// in this process or another, is [`crate::StorageError::InUse`].
    pub fn open_with(path: impl AsRef<Path>, options: OpenOptions) -> Result<Self, EngineError> {
        open::supported_format(path.as_ref())?;
        let lock = Arc::new(FolderLock::take(path.as_ref())?);
        Self::open_locked(path.as_ref(), options, lock)
    }

    /// [`Self::open_with`], for a caller that holds the folder's lock.
    pub(crate) fn open_locked(
        path: &Path,
        options: OpenOptions,
        folder_lock: Arc<FolderLock>,
    ) -> Result<Self, EngineError> {
        // An unbounded cache does not keep pages read one at a time, and that
        // is how sealed blocks are read under saved catalogues (D-050-88).
        let own_cache = options
            .block_cache_bytes
            .or(options.memory_budget.map(|budget| budget / 2))
            .or(options.saved_catalogue.then_some(CATALOGUE_CACHE));
        let block_cache = Arc::new(match &options.runtime {
            Some(shared) => shared.cache(own_cache),
            None => crate::block_cache::BlockCache::new(own_cache),
        });
        let recovered = open::recover(path, options, &block_cache)?;
        let window = match recovered.options.durability_window {
            Some(window)
                if recovered.options.replication == ReplicationGatePolicy::NotApplicable =>
            {
                Some(crate::durability::DurabilityWindow::start(
                    &recovered.root,
                    window,
                    Arc::clone(&recovered.store),
                    Arc::clone(&recovered.watermarks),
                )?)
            }
            _ => {
                crate::durability::remove_cut(&recovered.root)?;
                None
            }
        };
        // Zero means one thread per CPU, but never fewer than the shards the
        // database opened with, so a default open runs no slower than one
        // thread per shard did. Splits later add shards, not threads.
        let io_threads = match recovered.options.io_threads {
            0 => std::thread::available_parallelism()
                .map_or(1, |n| n.get())
                .max(recovered.tails.len()),
            n => n,
        };
        // Shards load under the tag filter the last open settled on, so an
        // unchanged plan builds the tag index once (D-050-56).
        let partitions = match recovered.options.index_partitions {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get()),
            n => n,
        };
        let runtime = match &recovered.options.runtime {
            Some(shared) => shared.clone(),
            None => crate::runtime::EngineRuntime::private(
                io_threads,
                partitions.clamp(1, crate::index::MAX_INDEX_PARTITIONS),
            )?,
        };
        let io_pool = Arc::clone(runtime.io());
        // Index rows past the memory budget go to sorted runs: half of it
        // for incidence (D-050-58), half for tags and scopes (D-050-60).
        let (spill, key_spill) = crate::index::spill_for(
            &recovered.root,
            recovered
                .options
                .index_memory_bytes
                .or(recovered.options.memory_budget.map(|b| b / 8)),
            partitions,
            recovered.tails.len(),
        )?;
        let view_filters: crate::shard_view::ViewFilters =
            Arc::new(crate::shard_view::ViewConfig::new(
                crate::index_recipe::read_cached_filters(&recovered.root),
                key_spill,
                recovered.options.saved_catalogue,
                recovered.order.clone(),
            ));
        let threads = open::threads(&recovered.options);
        let (root, router, io) = (&recovered.root, &recovered.router, &recovered.options.io);
        let loaded = recovered.tails.into_iter().zip(recovered.blocks);
        let shards = crate::parallel::map(
            threads,
            loaded.enumerate().collect(),
            |(index, (tail, blocks))| {
                ShardQueue::spawn_in(
                    &io_pool,
                    root,
                    usize::from(router.shard_id(index)),
                    blocks,
                    tail,
                    io.write_queue_capacity,
                    io.wal_group_commit_interval,
                    io.hot_segment_seal_threshold,
                    io.hot_segment_seal_bytes,
                    Arc::clone(&block_cache),
                    window.clone(),
                    Arc::clone(&view_filters),
                )
            },
        )
        .into_iter()
        .collect::<std::io::Result<Vec<_>>>()?;
        let branches = crate::branch_overlay::BranchStore::open(&recovered.root)?;
        let commits = CommitLog::open_in(&recovered.root, runtime.logs())?;
        let floor = crate::index::read_floor(&recovered.root);
        let layout = Arc::new(arc_swap::ArcSwap::from_pointee(Layout {
            router: Arc::new(recovered.router),
            shards,
        }));
        let views = ViewSource(Arc::downgrade(&layout));
        let db = Self {
            root: recovered.root,
            catalog: ScopeCatalog::with_kind_names(
                recovered.options.system_kind_names.unwrap_or_default(),
            ),
            watermarks: recovered.watermarks,
            store: recovered.store,
            layout,
            quarantined_blocks: recovered.quarantined_blocks.clone(),
            block_cache,
            branches,
            indexes: Indexes::new(
                runtime.index(),
                partitions,
                recovered.options.reverse_index.clone(),
                spill,
                crate::index::Reading {
                    names: recovered.options.system_kind_names.unwrap_or_default(),
                    order: recovered.order.clone(),
                },
                Some(views),
            ),
            io: recovered.options.io,
            fast_path: recovered.options.fast_path,
            stats: SessionWriteStats::default(),
            next_snapshot: AtomicU64::new(recovered.next_snapshot),
            fail_sync: Arc::new(AtomicBool::new(false)),
            fail_shard_hold: Arc::new(AtomicBool::new(false)),
            fail_checkpoint: Arc::new(AtomicBool::new(false)),
            fail_next_checkpoint: Arc::new(AtomicBool::new(false)),
            last_checkpoint_error: Mutex::new(None),
            rewrite_commits: AtomicBool::new(false),
            next_hold: AtomicU64::new(1),
            commits,
            next_commit_seq: AtomicU64::new(recovered.next_commit_seq),
            #[cfg(feature = "server")]
            queued_ids: Arc::default(),
            since_checkpoint: AtomicU64::new(0),
            checkpointing: AtomicBool::new(false),
            scope_commits: arc_swap::ArcSwap::from_pointee(ScopeCommits::new()),
            commit_order: Mutex::new(()),
            window,
            checkpoint_commits: recovered.options.checkpoint_commits,
            checkpoint_pacing: recovered.options.checkpoint_overhead,
            opened: std::time::Instant::now(),
            last_checkpoint_cost_ns: AtomicU64::new(0),
            last_checkpoint_end_ns: AtomicU64::new(0),
            capacity_bytes: recovered.options.capacity_bytes,
            replication: recovered.options.replication,
            commit_gate: Arc::new(RwLock::new(())),
            split_gate: RwLock::new(()),
            import_gate: Mutex::new(()),
            v3_marked: AtomicBool::new(false),
            replica: Mutex::new(recovered.replica),
            writers: Mutex::new(recovered.writers),
            claim_order: recovered.order,
            io_pool,
            memory_budget: recovered.options.memory_budget,
            index_plan: Arc::new(arc_swap::ArcSwap::from_pointee(
                crate::index_recipe::IndexPlan::undeclared(&recovered.options.reverse_index),
            )),
            undeclared_reverse: recovered.options.reverse_index.clone(),
            view_filters,
            recipes: Arc::new(Mutex::new(BTreeMap::new())),
            plan_dirty: AtomicBool::new(false),
            plan_status: Arc::new(PlanStatus::default()),
            plan_worker: Mutex::new(None),
            publish_gate: RwLock::new(()),
            commit_stage_hook: Mutex::new(None),
            folder_lock,
        };
        db.open_indexes(threads)?;
        if !floor.is_empty() {
            db.set_feed_floor(floor)?;
        }
        Ok(db)
    }

    /// Let go of the folder's lock, as the end of the process would. For
    /// tests that forget a database to look like a crash.
    #[cfg(feature = "fault-injection")]
    #[doc(hidden)]
    pub fn testing_release_folder(&self) {
        self.folder_lock.release();
    }

    #[cfg(feature = "fault-injection")]
    /// Next `sync_session_wal` returns an I/O error. The spec fault-injection
    /// rows use this; a caller that does not set it sees the real sync.
    pub fn testing_fail_next_sync(&self) {
        self.fail_sync.store(true, Ordering::SeqCst);
    }

    #[cfg(feature = "fault-injection")]
    /// Next two-phase shard hold fails after the first shard is written.
    /// Readers still see none of the intent. Reopen replays the checkpoint.
    pub fn testing_fail_next_shard_hold(&self) {
        self.fail_shard_hold.store(true, Ordering::SeqCst);
    }

    /// Whether a block is being written behind the commits (D-050-80).
    #[cfg(feature = "fault-injection")]
    #[doc(hidden)]
    pub fn testing_is_sealing(&self) -> bool {
        self.layout().shards.iter().any(|shard| shard.is_sealing())
    }

    #[cfg(feature = "fault-injection")]
    /// Embedded checkpoints are skipped until the handle drops without
    /// clearing this flag. Recovery then rebuilds from the session WAL.
    pub fn testing_skip_checkpoint(&self) {
        self.fail_checkpoint.store(true, Ordering::SeqCst);
    }

    #[cfg(feature = "fault-injection")]
    /// Next `checkpoint` returns an I/O error. `commit` still returns `Ok`.
    pub fn testing_fail_next_checkpoint(&self) {
        self.fail_next_checkpoint.store(true, Ordering::SeqCst);
    }

    /// Last checkpoint or post-publish commit-log failure, if any.
    pub fn checkpoint_health(&self) -> Option<String> {
        unwrap_lock(&self.last_checkpoint_error)
            .clone()
            .or_else(|| self.window.as_ref().and_then(|window| window.last_error()))
    }

    /// Wait until every commit returned so far is durable (D-050-52).
    ///
    /// Without a durability window each commit is durable when it returns,
    /// so this does nothing.
    pub fn flush_durable(&self) -> Result<(), EngineError> {
        match &self.window {
            Some(window) => Ok(window.flush()?),
            None => Ok(()),
        }
    }

    /// The durability window, if this open runs with one.
    pub fn durability_window(&self) -> Option<Duration> {
        self.window.as_ref().map(|window| window.window())
    }

    /// Make a commit's log group durable now, or within the window.
    fn sync_or_defer(&self, session: &WriteSession) -> std::io::Result<()> {
        match &self.window {
            None => session.sync_wal(),
            Some(window) => {
                {
                    let _hold = window.write_hold();
                    session.write_wal_group()?;
                }
                window.note_written();
                Ok(())
            }
        }
    }

    #[cfg(feature = "fault-injection")]
    /// Test-only: whether `session` still holds the unpublished guard.
    #[doc(hidden)]
    pub fn testing_session_held(&self, session: SessionId) -> bool {
        self.store.testing_is_held(session)
    }

    fn note_checkpoint_error(&self, err: impl ToString) {
        *unwrap_lock(&self.last_checkpoint_error) = Some(err.to_string());
    }

    #[cfg(feature = "fault-injection")]
    /// Run `hook` inside `commit` at each [`CommitStage`]. Test-only.
    #[doc(hidden)]
    pub fn testing_on_commit_stage(&self, hook: impl Fn(CommitStage) + Send + Sync + 'static) {
        *self
            .commit_stage_hook
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(Arc::new(hook));
    }

    fn note_commit_stage(&self, stage: CommitStage) {
        let hook = self
            .commit_stage_hook
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        if let Some(hook) = hook {
            hook(stage);
        }
    }

    fn embedded_commit_gate(&self) -> Option<std::sync::RwLockReadGuard<'_, ()>> {
        if self.embedded() {
            Some(unwrap_read(&self.commit_gate))
        } else {
            None
        }
    }

    fn embedded(&self) -> bool {
        self.replication == ReplicationGatePolicy::NotApplicable
    }

    /// Which shard holds which ids (D-050-48). `occupancy()[i]` and the
    /// shard at `routing().leaves()[i]` are the same shard.
    pub fn routing(&self) -> Arc<Router> {
        Arc::clone(&self.layout.load().router)
    }

    /// The current router and shard queues, loaded together.
    pub(crate) fn layout(&self) -> Arc<Layout> {
        self.layout.load_full()
    }

    /// Split shard `shard` of the closed database at `path` into two
    /// (D-050-48). See [`crate::reshard::split_shard`].
    pub fn split_shard(
        path: impl AsRef<Path>,
        options: OpenOptions,
        shard: u16,
    ) -> Result<(u16, u16), EngineError> {
        crate::reshard::split_shard(path.as_ref(), options, shard)
    }

    /// Split live shard `shard` into two while the database stays open
    /// (D-050-53). Returns the two new shard ids, low then high.
    ///
    /// The parent's sealed blocks are copied into the children first,
    /// with commits running. Then commits pause for the rest: blocks the
    /// parent sealed meanwhile and its unsealed tail. `meta/routing.bin` is
    /// renamed (the commit point), the children start, and the router and
    /// shards swap in one step. Readers holding an older view keep reading
    /// the parent; its files are removed at the next open. Embedded mode
    /// only.
    pub fn split_live(&self, shard: u16) -> Result<(u16, u16), EngineError> {
        if !self.embedded() {
            return Err(EngineError::Io(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "online splits need embedded mode",
            )));
        }
        let _split = unwrap_write(&self.split_gate);
        let before = self.layout();
        let position = before.router.position(shard).ok_or_else(|| {
            EngineError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("shard {shard} is not a live shard"),
            ))
        })?;
        let (low, high) = crate::reshard::fresh_ids(&self.root, &before.router)?;
        let next = before.router.split(shard, low, high)?;
        let low_at = next.position(low).expect("split names its child");
        let parent = Arc::clone(&before.shards[position]);
        let mut writer = SplitWriter::new(&self.root, low, high)?;

        // Copy what is sealed now, with commits running.
        let mut copied = std::collections::HashSet::new();
        let mut seen = std::collections::HashSet::new();
        let first = parent.view();
        for block in first.blocks.iter().rev() {
            copied.insert(block.id());
            writer.add_block(block, &mut seen, |id| next.route(id) != low_at)?;
        }
        writer.finish_chunks()?;
        crate::fsio::sync_dir(&self.root.path().join("shards"))?;
        // The children load the copied blocks now, still outside the pause.
        let mut children = Vec::with_capacity(2);
        for child in [low, high] {
            children.push(ShardQueue::spawn_in(
                &self.io_pool,
                &self.root,
                usize::from(child),
                crate::block_codec::load_shard_blocks(&self.root, child)?,
                Vec::new(),
                self.io.write_queue_capacity,
                self.io.wal_group_commit_interval,
                self.io.hot_segment_seal_threshold,
                self.io.hot_segment_seal_bytes,
                Arc::clone(&self.block_cache),
                self.window.clone(),
                Arc::clone(&self.view_filters),
            )?);
        }

        // Commits pause for the rest.
        let _gate = unwrap_write(&self.commit_gate);
        // No window flush is needed: the checkpoint below makes every
        // published claim durable at once, in every shard (D-050-52).
        parent.sync()?;
        let last = parent.view();
        // Oldest first, so each id's revisions arrive in order.
        let mut delta: [Vec<Claim>; 2] = [Vec::new(), Vec::new()];
        let rest = last
            .blocks
            .iter()
            .filter(|block| !copied.contains(&block.id()))
            .flat_map(|block| block.decoded().claims().to_vec())
            .chain(
                last.segments
                    .iter()
                    .flat_map(|segment| segment.iter().cloned()),
            );
        for claim in rest {
            if seen.insert(claim.residence_key()) {
                delta[usize::from(next.route(claim.id()) != low_at)].push(claim);
            }
        }
        for (child, claims) in children.iter().zip(delta) {
            if claims.is_empty() {
                continue;
            }
            let token = self.next_hold.fetch_add(1, Ordering::SeqCst);
            child.hold_batch(token, claims)?;
            child.flush_held_sync(token, true)?;
            child.publish_held(token)?;
        }
        // One record names the old shards and the children, so recovery
        // finds every tail's floor on either side of the rename below.
        let mut queues: Vec<(u16, &ShardQueue)> = before
            .shards
            .iter()
            .enumerate()
            .map(|(index, queue)| (before.router.shard_id(index), queue.as_ref()))
            .collect();
        queues.push((low, children[0].as_ref()));
        queues.push((high, children[1].as_ref()));
        self.write_checkpoint(&queues)?;
        crate::format::ensure_v7(&self.root)?;
        crate::routing::write(&self.root, &next)?;

        let mut shards = Vec::with_capacity(next.len());
        for leaf in next.leaves() {
            let queue = if leaf.shard == low {
                Arc::clone(&children[0])
            } else if leaf.shard == high {
                Arc::clone(&children[1])
            } else {
                let at = before
                    .router
                    .position(leaf.shard)
                    .expect("every other leaf is unchanged");
                Arc::clone(&before.shards[at])
            };
            shards.push(queue);
        }
        self.layout.store(Arc::new(Layout {
            router: Arc::new(next),
            shards,
        }));
        Ok((low, high))
    }

    pub fn occupancy(&self) -> Vec<usize> {
        let layout = self.layout();
        layout
            .shards
            .iter()
            .map(|shard| shard.occupancy())
            .collect()
    }

    pub fn seal(&self) -> Result<(), EngineError> {
        let _split = unwrap_read(&self.split_gate);
        let layout = self.layout();
        for shard in &layout.shards {
            shard.seal()?;
        }
        if self.embedded() {
            self.checkpoint()?;
        }
        Ok(())
    }

    pub fn compact(&self, policy: CompactionPolicy) -> Result<(), EngineError> {
        let _split = unwrap_read(&self.split_gate);
        let layout = self.layout();
        for shard in &layout.shards {
            shard.compact(policy)?;
        }
        if self.view_filters.catalogue() && self.embedded() {
            // The indexes read the catalogues of blocks that are gone, and
            // keep those blocks in memory. Commits are held off only while
            // the views are taken; replicated ones cannot be, so there the
            // old blocks stay until the next open.
            let gate = unwrap_write(&self.commit_gate);
            let source = crate::index::RebuildSource::Views(self.routed_views());
            let done = self.indexes.start_rebuild(source, None);
            drop(gate);
            done.recv()
                .map_err(|_| std::io::Error::other("index workers stopped"))?;
        }
        if self.embedded() {
            self.checkpoint()?;
        }
        Ok(())
    }

    /// Import claims that already carry revisions, as resharding or a copy
    /// from another database does. They are not stamped again and not
    /// validated: they were validated where they were written, and a batch
    /// can hold a chart and the places that need it in any order. One commit
    /// is recorded per source session (M7). Branch merges do not come here:
    /// they commit through a session.
    ///
    /// The claims keep their session numbers, so this is for restoring a
    /// ledger, not for syncing with a live one: claims added to a session
    /// that has finished here are in cuts and behind feed cursors taken
    /// before. [`Self::import_batch`] has no such gap (D-050-65).
    ///
    /// Each call checkpoints once, so pass a large batch rather than calling
    /// it per claim. An empty batch does nothing.
    ///
    /// `(id, revision)` names one claim forever (CF1). A claim whose key is
    /// already stored with the same bytes is skipped, so a re-sent import is
    /// a no-op. A different claim under a stored key, or two different
    /// claims under one key in the batch, is `EngineError::TwinRevision` and
    /// nothing is written.
    pub fn merge_claims(&self, claims: Vec<Claim>) -> Result<(), EngineError> {
        if claims.is_empty() {
            return Ok(());
        }
        let _import = self.import_gate.lock().unwrap_or_else(|e| e.into_inner());
        self.merge_claims_locked(claims)
    }

    /// [`Self::merge_claims`] under the import gate.
    pub(crate) fn merge_claims_locked(&self, claims: Vec<Claim>) -> Result<(), EngineError> {
        let admitted = self.without_twins(claims)?;
        if admitted.is_empty() {
            return Ok(());
        }
        self.publish_import(admitted, &[])
    }

    /// Publish and record checked imported claims. `fresh` are the sessions
    /// minted for this import: they are open, so no cut admits what is in
    /// them yet, and they fold together once every claim is published
    /// (D-050-65). They fold on a failure too: nothing is added to them
    /// later, and a retry must not find claims no cut will ever admit.
    pub(crate) fn publish_import(
        &self,
        admitted: Vec<Claim>,
        fresh: &[SessionId],
    ) -> Result<(), EngineError> {
        let mut highest: BTreeMap<SessionId, RevisionId> = fresh
            .iter()
            .map(|session| (*session, RevisionId::ZERO))
            .collect();
        for claim in &admitted {
            if let Some(highest) = highest.get_mut(&claim.session()) {
                *highest = claim.revision().max(*highest);
            }
        }
        let highest: Vec<(SessionId, RevisionId)> = highest.into_iter().collect();
        let gate = self.embedded_commit_gate();
        let published = self
            .note_codec(&admitted)
            .map_err(EngineError::from)
            .and_then(|()| self.publish_intent(&admitted));
        if !highest.is_empty() {
            self.watermarks.fold_imported(&highest);
        }
        published?;
        let mut by_session: BTreeMap<SessionId, Vec<Claim>> = BTreeMap::new();
        for claim in admitted {
            by_session.entry(claim.session()).or_default().push(claim);
        }
        for (session, claims) in by_session {
            let revisions = || claims.iter().map(Claim::revision);
            let (Some(first), Some(last)) = (revisions().min(), revisions().max()) else {
                continue;
            };
            self.record_commit(session, first, last, &claims)?;
        }
        drop(gate);
        if self.embedded() {
            self.checkpoint()?;
        }
        self.after_commit()
    }

    /// Mark the database format 8 before the first codec version 3 claim
    /// is written anywhere (D-050-62).
    pub(crate) fn note_codec(&self, claims: &[Claim]) -> std::io::Result<()> {
        if self.v3_marked.load(Ordering::Acquire) || !claims.iter().any(Claim::needs_v3) {
            return Ok(());
        }
        crate::format::ensure_v8(&self.root)?;
        self.v3_marked.store(true, Ordering::Release);
        Ok(())
    }

    /// Drop claims already stored byte for byte; refuse a twin (CF1).
    fn without_twins(&self, claims: Vec<Claim>) -> Result<Vec<Claim>, EngineError> {
        let mut batch: HashMap<(NodeId, RevisionId), Claim> = HashMap::new();
        let mut out = Vec::with_capacity(claims.len());
        for claim in &claims {
            crate::validate::check_envelope(claim)?;
        }
        for claim in claims {
            let key = claim.residence_key();
            if let Some(earlier) = batch.get(&key) {
                if *earlier != claim {
                    return Err(EngineError::TwinRevision {
                        id: key.0,
                        revision: key.1,
                    });
                }
                continue;
            }
            batch.insert(key, claim.clone());
            out.push(claim);
        }
        let mut by_id: BTreeMap<NodeId, Vec<RevisionId>> = BTreeMap::new();
        for claim in &out {
            by_id.entry(claim.id()).or_default().push(claim.revision());
        }
        let mut known: std::collections::HashSet<(NodeId, RevisionId)> =
            std::collections::HashSet::new();
        for id in by_id.keys() {
            for stored in self.claims_for(*id) {
                let key = stored.residence_key();
                let Some(incoming) = batch.get(&key) else {
                    continue;
                };
                if *incoming != stored {
                    return Err(EngineError::TwinRevision {
                        id: key.0,
                        revision: key.1,
                    });
                }
                known.insert(key);
            }
        }
        out.retain(|claim| !known.contains(&claim.residence_key()));
        Ok(out)
    }

    pub fn claims_for(&self, id: NodeId) -> Vec<Claim> {
        let layout = self.layout();
        let index = layout.router.route(id);
        let mut out = layout.shards[index].claims_for(id);
        self.claim_order.sort_by(&mut out, Claim::revision);
        out
    }

    pub fn capture_snapshot(&self, scopes: BTreeSet<SpaceId>) -> Result<Snapshot, EngineError> {
        let id = self.next_snapshot.fetch_add(1, Ordering::Relaxed);
        let snapshot = Snapshot {
            id,
            vector: self.watermarks.capture_version_vector(),
            scopes,
        };
        snapshot_store::save_snapshot(&self.root, &snapshot)?;
        Ok(snapshot)
    }

    pub fn open_snapshot(&self, id: u64) -> Result<Snapshot, EngineError> {
        Ok(snapshot_store::load_snapshot(&self.root, id)?)
    }

    pub fn query_snapshot(&self, snapshot: &Snapshot, scope: SpaceId) -> Vec<Claim> {
        if !snapshot.admits(scope) {
            return Vec::new();
        }
        self.latest_in_scope(scope, |session, revision| {
            snapshot
                .vector
                .get(session)
                .is_some_and(|ceiling| revision <= ceiling)
        })
    }

    /// By id, each id's revisions from oldest to newest.
    fn sort_by_id(&self, claims: &mut [Claim]) {
        claims.sort_by(|a, b| {
            let newer = || self.claim_order.compare(a.revision(), b.revision());
            a.id().cmp(&b.id()).then_with(newer)
        });
    }

    pub fn export_claims(&self) -> Vec<Claim> {
        let mut claims = self.all_claims();
        self.sort_by_id(&mut claims);
        claims
    }

    /// The session and revisions of every commit, in order.
    pub(crate) fn commit_spans(&self) -> Result<Vec<crate::scope_commit::Span>, EngineError> {
        Ok(self.commits.spans()?)
    }

    /// Session, revision and id of every stored claim. Reads no claim body.
    pub(crate) fn revision_keys(&self) -> Vec<crate::commit_backfill::UnrecordedClaim> {
        let layout = self.layout();
        let mut out = Vec::new();
        for shard in &layout.shards {
            let view = shard.view();
            view.for_each_history(|id, rows| {
                out.extend(
                    rows.iter()
                        .map(|meta| crate::commit_backfill::UnrecordedClaim {
                            session: meta.session(),
                            revision: meta.revision(),
                            id,
                        }),
                );
            });
        }
        out
    }

    pub fn catalog(&self) -> &ScopeCatalog {
        &self.catalog
    }

    /// Which spellings are system kinds in this database (D-050-61).
    pub fn system_kind_names(&self) -> SystemKindNames {
        self.catalog.snapshot().kind_names
    }

    /// The live `idb:kind_definition` claims, by the kind each describes
    /// (CF9). Two live definitions of one kind are both returned, newest
    /// first.
    pub fn kind_definitions(
        &self,
    ) -> BTreeMap<String, Vec<crate::kind_definition::KindDefinitionClaim>> {
        crate::kind_definition::live_definitions_in(
            &self.export_claims(),
            self.system_kind_names(),
            &self.claim_order,
        )
    }

    pub fn io_config(&self) -> &IoThreadConfig {
        &self.io
    }

    /// Seal limits kept for the residence phase. Reading them keeps the
    /// transplanted I/O config honest.
    pub fn seal_limits(&self) -> (usize, usize) {
        (
            self.io.hot_segment_seal_threshold,
            self.io.hot_segment_seal_bytes,
        )
    }

    pub fn io_stats(&self) -> IoStats {
        let snap = self.stats.snapshot();
        IoStats {
            fast_path_seal_success: snap.fast_path_seal_success,
            fast_path_seal_timeout: snap.fast_path_seal_timeout,
            fast_path_wal_fallback: snap.fast_path_wal_fallback,
            ..IoStats::default()
        }
    }

    pub fn open_session(&self) -> Result<WriteSession, EngineError> {
        let session = match &self.window {
            // Minted and registered under one hold, so a durability cut
            // either lists this session or predates it (D-050-52).
            Some(window) => {
                let _hold = window.write_hold();
                let session = WriteSession::open(&self.watermarks, Arc::clone(&self.store))?;
                session.set_window(Arc::clone(window));
                session
            }
            None => WriteSession::open(&self.watermarks, Arc::clone(&self.store))?,
        };
        Ok(session)
    }

    pub fn assert_claim(
        &self,
        session: &WriteSession,
        claim: Claim,
    ) -> Result<RevisionId, EngineError> {
        self.append_claim(session, claim, IntentOperationKind::Insert)
    }

    pub(crate) fn append_claim(
        &self,
        session: &WriteSession,
        claim: Claim,
        kind: IntentOperationKind,
    ) -> Result<RevisionId, EngineError> {
        let revision = session.stamp()?;
        self.append_stamped(session, claim.at_revision(revision), kind)?;
        Ok(revision)
    }

    /// Queue a claim that already has a revision `session` stamped. On an
    /// error the revision is retired.
    pub(crate) fn append_stamped(
        &self,
        session: &WriteSession,
        claim: Claim,
        kind: IntentOperationKind,
    ) -> Result<(), EngineError> {
        let queued = (|| {
            self.check_claim(&claim, ReadView::Live)?;
            self.check_earlier(claim.id())?;
            self.note_codec(std::slice::from_ref(&claim))?;
            Ok(session.append_wal(&claim)?)
        })();
        match queued {
            Ok(()) => session.note(claim, kind),
            Err(ref err) => session.retire_failed(claim.revision(), EngineError::to_string(err)),
        }
        queued
    }

    /// The first write to an id that is only in saved catalogues brings its
    /// claims to memory (D-050-88). Refuse it here if they cannot be read:
    /// later it would stop the index worker, after the commit.
    fn check_earlier(&self, id: NodeId) -> Result<(), EngineError> {
        let layout = self.layout();
        let view = layout.shards[layout.router.route(id)].view();
        let Some(base) = view.base().filter(|_| !view.is_recent(id)) else {
            return Ok(());
        };
        match base.unreadable(&self.root, id)? {
            None => Ok(()),
            Some(block) => Err(crate::StorageError::Corrupt(format!(
                "block {} of shard {} is damaged and holds earlier claims of {id:?}; \
                 the next open sets it aside",
                block.local, block.shard
            ))
            .into()),
        }
    }

    /// Whether `claim` may be written where `view` reads.
    pub(crate) fn check_claim(&self, claim: &Claim, view: ReadView<'_>) -> Result<(), EngineError> {
        let snapshot = self.catalog.snapshot();
        validate_claim(claim, &snapshot)?;
        self.check_slot(claim, &snapshot, view)
    }

    /// An exclusive scope refuses a claim on a slot another session holds
    /// live (D-050-44). A tombstone always passes, so a holder can free it.
    fn check_slot(
        &self,
        claim: &Claim,
        snapshot: &crate::catalog::CatalogSnapshot,
        view: ReadView<'_>,
    ) -> Result<(), EngineError> {
        let exclusive = snapshot
            .scopes
            .get(&claim.scope())
            .is_some_and(|entry| entry.allocation == crate::catalog::Allocation::Exclusive);
        if !exclusive || claim.tombstone() {
            return Ok(());
        }
        match self.fetch_latest(claim.id(), view) {
            Some(holder) if holder.session() != claim.session() => Err(EngineError::SlotOccupied {
                id: claim.id(),
                holder: holder.session(),
            }),
            _ => Ok(()),
        }
    }

    /// Allotted, used and void bytes of the database directory (D-050-44).
    pub fn space(&self) -> Result<SpaceReport, EngineError> {
        Ok(SpaceReport {
            allotted: self.capacity_bytes,
            used: directory_bytes(&self.root)?,
        })
    }

    pub(crate) fn check_capacity(&self) -> Result<(), EngineError> {
        let Some(allotted) = self.capacity_bytes else {
            return Ok(());
        };
        let used = directory_bytes(&self.root)?;
        if used >= allotted {
            return Err(EngineError::CapacityFull { allotted, used });
        }
        Ok(())
    }

    pub fn sync_session_wal(&self, session: &WriteSession) -> Result<DurableIntent, EngineError> {
        self.check_capacity()?;
        // The WAL fsync is the durability boundary either way. While shard
        // blocks do not exist yet, an enabled fast path records a seal and
        // still publishes through this same sync.
        if self.fail_sync.swap(false, Ordering::SeqCst) {
            return Err(EngineError::Io(std::io::Error::other(
                "injected sync failure",
            )));
        }
        session.sync_wal()?;
        if let Some(window) = &self.window {
            // Durable only once a cut names it (D-050-52).
            window.flush()?;
        }
        let medium = select_medium(&self.fast_path, self.fast_path.enabled, &self.stats);
        Ok(session.mark_durable(medium))
    }

    /// One WAL sync of the pending claims and the intent, then publish.
    pub fn commit(&self, session: &WriteSession) -> Result<IntentCommitOutcome, EngineError> {
        self.check_capacity()?;
        if self.fail_sync.swap(false, Ordering::SeqCst) {
            return Err(EngineError::Io(std::io::Error::other(
                "injected sync failure",
            )));
        }
        let gate = self.embedded_commit_gate();
        let checkpoint = session.peek_checkpoint().map_err(EngineError::Intent)?;
        // A consumed commit_seq after a failed sync is fine; gaps are allowed (S7).
        let seq = self.next_commit_seq.fetch_add(1, Ordering::SeqCst);
        let checkpoint = checkpoint.with_commit_seq(seq);
        let mark = session.wal_mark();
        session.append_intent(&checkpoint)?;
        let logged = session.wal_mark().pending_bytes;
        if let Err(err) = self.sync_or_defer(session) {
            session.wal_rollback_to(mark);
            return Err(err.into());
        }
        let (_checkpoint, claims) = session.take_pending().map_err(EngineError::Intent)?;
        self.note_commit_stage(CommitStage::AfterWalSync);
        let hold = self.store.hold_unpublished(session.id());
        let outcome = self
            .finish_commit(session, checkpoint, claims)
            .map_err(|err| self.committed_with_error(session, err));
        drop(hold);
        drop(gate);
        if self.embedded() {
            self.maybe_checkpoint(logged);
        }
        if outcome.is_ok() {
            self.after_commit()?;
        }
        outcome
    }

    pub fn commit_session_intent(
        &self,
        session: &WriteSession,
        durable: &DurableIntent,
    ) -> Result<IntentCommitOutcome, EngineError> {
        let gate = self.embedded_commit_gate();
        if durable.session != session.id() {
            return Err(EngineError::Intent(
                "durable intent token session mismatch".into(),
            ));
        }
        let checkpoint = session.peek_checkpoint().map_err(EngineError::Intent)?;
        let seq = self.next_commit_seq.fetch_add(1, Ordering::SeqCst);
        let checkpoint = checkpoint.with_commit_seq(seq);
        let mark = session.wal_mark();
        session.append_intent(&checkpoint)?;
        let logged = session.wal_mark().pending_bytes;
        if let Err(err) = self.sync_or_defer(session) {
            session.wal_rollback_to(mark);
            return Err(err.into());
        }
        let (_checkpoint, claims, _medium) = session
            .take_durable_pending(durable)
            .map_err(EngineError::Intent)?;
        self.note_commit_stage(CommitStage::AfterWalSync);
        let hold = self.store.hold_unpublished(session.id());
        let outcome = self
            .finish_commit(session, checkpoint, claims)
            .map_err(|err| self.committed_with_error(session, err));
        drop(hold);
        drop(gate);
        if self.embedded() {
            self.maybe_checkpoint(logged);
        }
        if outcome.is_ok() {
            self.after_commit()?;
        }
        outcome
    }

    /// A failure after the WAL fsync. The intent is durable: keep its log
    /// so reopen finishes it, and tell the caller not to retry (H3).
    fn committed_with_error(&self, session: &WriteSession, err: EngineError) -> EngineError {
        self.store.retain_wal(session.id());
        match err {
            already @ EngineError::CommittedWithError(_) => already,
            other => EngineError::CommittedWithError(Box::new(other)),
        }
    }

    fn finish_commit(
        &self,
        session: &WriteSession,
        checkpoint: crate::intent::IntentCheckpoint,
        claims: Vec<Claim>,
    ) -> Result<IntentCommitOutcome, EngineError> {
        let layout = self.layout();
        self.publish_intent(&claims)?;
        self.note_commit_stage(CommitStage::AfterPublish);
        // Collisions read the view after this intent is visible (M8). Of
        // two commits racing on one id, the one that publishes second then
        // always sees the first; computed before publish, both could see
        // neither. This intent's own revisions are not prior writes.
        let mut newest: std::collections::HashMap<NodeId, RevisionId> =
            std::collections::HashMap::with_capacity(claims.len());
        for claim in &claims {
            let entry = newest.entry(claim.id()).or_insert(claim.revision());
            if self.claim_order.is_newer(claim.revision(), *entry) {
                *entry = claim.revision();
            }
        }
        let mut superseded = Vec::new();
        let collisions = collision::evaluate_with(&claims, |id| {
            let index = layout.router.route(id);
            let history = layout.shards[index]
                .view()
                .history(id)
                .map(std::borrow::Cow::into_owned)
                .unwrap_or_default();
            // History is in revision order: the last row is the newest.
            if let (Some(last), Some(ours)) = (history.last(), newest.get(&id)) {
                if self.claim_order.is_newer(last.revision(), *ours) {
                    superseded.push(id);
                }
            }
            history
        });
        session.retire_commit(claims.iter().map(Claim::revision));
        if let Some(last) = claims.last() {
            let through = last.revision();
            session.note_committed(through)?;
            self.store.mark_sealed(session.id(), through)?;
            self.store.mark_collision(session.id(), through)?;
            if self.store.policy() == ReplicationGatePolicy::NotApplicable {
                self.store.mark_replication(session.id(), through)?;
            }
            let first = claims.first().map(Claim::revision).unwrap_or(through);
            if let Err(err) = self.record_commit(session.id(), first, through, &claims) {
                if self.embedded() {
                    // Durable through the WAL; recovery rebuilds commits.bin.
                    // Until the next checkpoint rewrite, cut_for_revision for
                    // this commit returns an error.
                    self.note_checkpoint_error(&err);
                    self.rewrite_commits.store(true, Ordering::SeqCst);
                } else {
                    return Err(err);
                }
            }
            self.note_commit_stage(CommitStage::AfterRecordCommit);
            if !self.embedded() {
                session.truncate_committed_wal()?;
            }
        }
        superseded.sort();
        superseded.dedup();
        Ok(IntentCommitOutcome {
            checkpoint,
            collisions,
            superseded,
            vector: self.watermarks.capture_version_vector(),
        })
    }

    /// After a commit that logged `logged` bytes.
    fn maybe_checkpoint(&self, logged: u64) {
        let n = self.since_checkpoint.fetch_add(1, Ordering::SeqCst) + 1;
        if self.checkpoint_commits > 0
            && n >= self.checkpoint_commits
            && self.checkpoint_due(n)
            // One is enough: the others that reach the count meanwhile would
            // each run another right after it.
            && !self.checkpointing.swap(true, Ordering::SeqCst)
        {
            if self.seals_settled() || n >= self.checkpoint_ceiling() {
                if let Err(err) = self.timed_checkpoint() {
                    self.note_checkpoint_error(err);
                }
                self.pause_seals(false);
            }
            self.checkpointing.store(false, Ordering::SeqCst);
        }
        let budget = COVERED_BYTES_PER_COMMIT.saturating_add(logged.saturating_mul(2));
        if let Err(err) = self
            .store
            .drop_covered_logs(COVERED_LOGS_PER_COMMIT, budget)
        {
            self.note_checkpoint_error(err);
        }
    }

    /// Commits after which a checkpoint runs whatever it costs.
    fn checkpoint_ceiling(&self) -> u64 {
        self.checkpoint_commits.saturating_mul(64)
    }

    /// Whether a count-triggered checkpoint should run now (D-050-49).
    ///
    /// A checkpoint fsyncs every shard and every live WAL and holds the
    /// commit gate, so its cost grows with shards and sessions, not with
    /// the commits it covers. A fixed count of small commits can then spend
    /// most of the time checkpointing. With pacing on, a checkpoint waits
    /// until the time since the last one is at least its measured cost
    /// divided by the overhead share. A ceiling of 64 times the count still
    /// bounds how much WAL recovery may replay.
    fn checkpoint_due(&self, since: u64) -> bool {
        let Some(share) = self.checkpoint_pacing else {
            return true;
        };
        if since >= self.checkpoint_ceiling() {
            return true;
        }
        let cost = self.last_checkpoint_cost_ns.load(Ordering::Relaxed) as f64;
        let end = self.last_checkpoint_end_ns.load(Ordering::Relaxed);
        let now = self.opened.elapsed().as_nanos() as u64;
        (now.saturating_sub(end) as f64) * share >= cost
    }

    /// Accept that `meta/commits.bin` of the closed database at `path` is
    /// missing or damaged, and make it openable again (D-050-67). The
    /// records before the damage are kept, and open adds what the session
    /// logs still hold. The rest is gone: restore the file from a backup
    /// instead if there is one.
    pub fn repair_commit_log(path: impl AsRef<Path>) -> Result<usize, EngineError> {
        Self::repair_commit_log_with(path, None)
    }

    /// [`Self::repair_commit_log`] of a database that may be encrypted.
    pub fn repair_commit_log_with(
        path: impl AsRef<Path>,
        encryption: Option<&crate::encryption::Encryption>,
    ) -> Result<usize, EngineError> {
        let _lock = FolderLock::take_existing(path.as_ref())?;
        let root = crate::encryption::unlock_root(path.as_ref(), encryption)?;
        Ok(crate::commit_log::repair(&root)?)
    }

    /// Make the closed database at `path` openable again when a shard's tail
    /// log is damaged (D-050-76). Every record that passes its checksum is
    /// kept, the rest is gone, and each log is copied beside itself first.
    /// Returns what was done to each damaged log. If there is a backup,
    /// restore it instead. A log without checksums cannot be repaired.
    pub fn repair_shard_logs(
        path: impl AsRef<Path>,
    ) -> Result<Vec<crate::shard_log::ShardRepair>, EngineError> {
        Self::repair_shard_logs_with(path, None)
    }

    /// [`Self::repair_shard_logs`] of a database that may be encrypted. If
    /// the first 48 bytes of a log are damaged, none of its records can be
    /// decrypted any more.
    pub fn repair_shard_logs_with(
        path: impl AsRef<Path>,
        encryption: Option<&crate::encryption::Encryption>,
    ) -> Result<Vec<crate::shard_log::ShardRepair>, EngineError> {
        let _lock = FolderLock::take_existing(path.as_ref())?;
        let root = crate::encryption::unlock_root(path.as_ref(), encryption)?;
        Ok(crate::shard_log::repair(&root)?)
    }

    /// Make the closed database at `path` openable again when a branch's log
    /// is damaged before its end, which refuses the open (D-050-96). Every
    /// commit that passes its checksum is kept, the rest is gone, and each
    /// log is copied beside itself first. Returns what was done to each
    /// damaged log. Main is not touched. If there is a backup, restore it
    /// instead.
    pub fn repair_branch_logs(
        path: impl AsRef<Path>,
    ) -> Result<Vec<crate::BranchRepair>, EngineError> {
        Self::repair_branch_logs_with(path, None)
    }

    /// [`Self::repair_branch_logs`] of a database that may be encrypted. If
    /// the first 48 bytes of a log are damaged, none of its commits can be
    /// decrypted any more, and the branch is left with nothing written on it.
    pub fn repair_branch_logs_with(
        path: impl AsRef<Path>,
        encryption: Option<&crate::encryption::Encryption>,
    ) -> Result<Vec<crate::BranchRepair>, EngineError> {
        let _lock = FolderLock::take_existing(path.as_ref())?;
        let root = crate::encryption::unlock_root(path.as_ref(), encryption)?;
        Ok(crate::branch_overlay::repair(&root)?)
    }

    /// Fsync shards and `commits.bin`, persist retirement markers, then
    /// truncate live WALs and delete idle finished logs.
    pub fn checkpoint(&self) -> Result<(), EngineError> {
        self.timed_checkpoint()?;
        self.store
            .drop_covered_logs(usize::MAX, u64::MAX)
            .inspect_err(|err| self.note_checkpoint_error(err))?;
        Ok(())
    }

    /// Whether no block is being written. A checkpoint waits for the ones
    /// under way, with every commit waiting behind it, so one that can be
    /// put off is, and no new seal starts before it has run (D-050-80).
    fn seals_settled(&self) -> bool {
        self.pause_seals(true);
        let layout = self.layout();
        !layout.shards.iter().any(|shard| shard.is_sealing())
    }

    fn pause_seals(&self, pause: bool) {
        for shard in &self.layout().shards {
            shard.pause_seals(pause);
        }
    }

    /// A checkpoint without deleting the session logs it covers.
    fn timed_checkpoint(&self) -> Result<(), EngineError> {
        let started = self.opened.elapsed().as_nanos() as u64;
        let result = self.checkpoint_inner();
        let ended = self.opened.elapsed().as_nanos() as u64;
        self.last_checkpoint_cost_ns
            .store(ended.saturating_sub(started), Ordering::Relaxed);
        self.last_checkpoint_end_ns.store(ended, Ordering::Relaxed);
        result
    }

    fn checkpoint_inner(&self) -> Result<(), EngineError> {
        if !self.embedded() {
            return Ok(());
        }
        let _gate = unwrap_write(&self.commit_gate);
        // After the gate: a split swaps the layout only while holding it.
        let layout = self.layout();
        self.watermarks.sweep_closing();
        if self.fail_checkpoint.load(Ordering::SeqCst) {
            return Ok(());
        }
        if self.fail_next_checkpoint.swap(false, Ordering::SeqCst) {
            return Err(EngineError::Io(std::io::Error::other(
                "injected checkpoint failure",
            )));
        }
        let queues: Vec<(u16, &ShardQueue)> = layout
            .shards
            .iter()
            .enumerate()
            .map(|(index, shard)| (layout.router.shard_id(index), shard.as_ref()))
            .collect();
        self.write_checkpoint(&queues)
    }

    /// Copy this database to `to`, which must not exist or be empty, while
    /// it stays open and in use (D-050-95).
    ///
    /// The copy holds every commit that returned before the copy's moment,
    /// and none after it. Commits wait only while the logs are copied: that
    /// is about one block's worth for each shard, however large the
    /// database, and [`BackupReport::paused`] says how long it took. Reads
    /// never wait. An explicit seal, compaction or live split does, until
    /// the copy is made.
    ///
    /// It appears at `to` once it is complete and synced; until then it is
    /// `to` with `.partial` at the end. One left by a crash has to be deleted
    /// first, so give each backup a name of its own.
    ///
    /// Everything copied is checked. What was found damaged is copied as it
    /// is and named in [`BackupReport::damaged`]: keep the older backups then.
    ///
    /// The copy has the format, the keys and the replica id of this one.
    /// [`crate::backup::restore`] puts it back. Embedded mode only.
    pub fn backup(&self, to: impl AsRef<Path>) -> Result<BackupReport, EngineError> {
        if !self.embedded() {
            return Err(EngineError::Io(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "backups of an open database need embedded mode",
            )));
        }
        // One made before 0.8.0 may have no replica id yet, and the copy has to
        // know whose copy it is.
        self.replica_id()?;
        crate::backup::build(&self.root, to.as_ref(), |copy| {
            // No compaction removes a block, and no split a shard.
            let _split = unwrap_write(&self.split_gate);
            let router = self.routing();
            copy.blocks(&router)?;
            let gate = unwrap_write(&self.commit_gate);
            let started = std::time::Instant::now();
            let layout = self.layout();
            let queues: Vec<(u16, &ShardQueue)> = layout
                .shards
                .iter()
                .enumerate()
                .map(|(index, shard)| (layout.router.shard_id(index), shard.as_ref()))
                .collect();
            // Every commit is in the shards and `commits.bin` after this,
            // but for those a session log is kept for.
            self.write_checkpoint(&queues)?;
            let kept = self.store.kept_logs();
            self.branches.hold(|| copy.rest(&router, &kept))?;
            drop(gate);
            Ok(started.elapsed())
        })
    }

    /// The body of a checkpoint, with the commit gate held: sync `queues`,
    /// record their lengths, then shrink the logs.
    fn write_checkpoint(&self, queues: &[(u16, &ShardQueue)]) -> Result<(), EngineError> {
        let mut shards = Vec::with_capacity(queues.len());
        let mut blocks = Vec::with_capacity(queues.len());
        // All at once: the logs are separate files, and commits wait.
        let started: Vec<_> = queues
            .iter()
            .map(|(id, shard)| (id, shard.start_sync()))
            .collect();
        for (id, synced) in started {
            let (len, next_block) = synced?.recv().map_err(|_| {
                EngineError::Io(std::io::Error::other("a shard stopped before its sync"))
            })??;
            shards.push((*id, len));
            blocks.push((*id, next_block));
        }
        // `sync` is queued behind every append sent before the gate, so
        // the failure flag is settled once it returns.
        self.sync_commits()?;
        if self.commits.take_queued_failure() {
            self.note_checkpoint_error("a queued commits.bin append failed");
            self.rewrite_commits.store(true, Ordering::SeqCst);
        }
        if self.rewrite_commits.load(Ordering::SeqCst) {
            self.rebuild_commits_from_wals()?;
            self.rewrite_commits.store(false, Ordering::SeqCst);
            self.sync_commits()?;
        }
        crate::checkpoint::write(
            &self.root,
            &crate::checkpoint::CheckpointRecord {
                shards,
                blocks,
                commits_len: crate::checkpoint::current_commits_len(&self.root),
            },
        )?;
        self.store.persist_markers()?;
        self.store.truncate_live_wals()?;
        if let Some(window) = &self.window {
            // The logs just shrank; a cut with their old lengths would let
            // later unsynced groups survive a crash.
            window.flush()?;
        }
        self.store.cover_closed_logs();
        self.since_checkpoint.store(0, Ordering::SeqCst);
        for (_, shard) in queues {
            shard.pause_seals(false);
        }
        *unwrap_lock(&self.last_checkpoint_error) = None;
        Ok(())
    }

    /// Fsync `commits.bin`. After a failure only a file written anew can be
    /// trusted, so the next checkpoint does that (D-050-98).
    fn sync_commits(&self) -> Result<(), EngineError> {
        Ok(self
            .commits
            .sync()
            .inspect_err(|_| self.rewrite_commits.store(true, Ordering::SeqCst))?)
    }

    fn rebuild_commits_from_wals(&self) -> Result<(), EngineError> {
        let mut records = self.commits.records();
        let mut seen: BTreeSet<(u32, RevisionId, RevisionId)> = records
            .iter()
            .map(|record| (record.session.0, record.first, record.last))
            .collect();
        let mut missing = Vec::new();
        for session in crate::session_wal::list_session_wal_ids(&self.root)? {
            let frames = crate::session_wal::SessionWalReader::open(&self.root, session)
                .and_then(|reader| reader.read_committed_frames())?;
            for frame in frames {
                if let crate::session_wal::SessionWalFrame::Intent(checkpoint) = frame {
                    if seen.insert((
                        session.0,
                        checkpoint.first_revision,
                        checkpoint.last_revision,
                    )) {
                        missing.push((session, checkpoint));
                    }
                }
            }
        }
        missing.sort_by_key(|(_, checkpoint)| (checkpoint.commit_seq, checkpoint.last_revision));
        let mut vector = records
            .last()
            .map(|record| record.vector.clone())
            .unwrap_or_default();
        for (session, checkpoint) in missing {
            vector.insert(session, checkpoint.last_revision);
            records.push(CommitRecord {
                session,
                first: checkpoint.first_revision,
                last: checkpoint.last_revision,
                vector: vector.clone(),
            });
        }
        self.commits.rewrite(records)?;
        Ok(())
    }

    /// Session-0 allocator. One legacy stream, applied directly to its shard.
    ///
    /// Legacy writes have no session WAL, so each call is made durable by a
    /// checkpoint, which fsyncs every shard. For a bulk load use
    /// [`Database::insert_legacy_many`], which checkpoints once.
    pub fn insert_legacy(
        &self,
        scope: SpaceId,
        payload: Vec<u8>,
    ) -> Result<RevisionId, EngineError> {
        let revision = self.insert_legacy_unsynced(scope, payload)?;
        if self.embedded() {
            self.checkpoint()?;
        }
        Ok(revision)
    }

    /// [`Database::insert_legacy`] for many payloads, with one checkpoint at
    /// the end instead of one per payload. On an error the payloads before
    /// it are published, and they are made durable before the error returns.
    pub fn insert_legacy_many(
        &self,
        scope: SpaceId,
        payloads: impl IntoIterator<Item = Vec<u8>>,
    ) -> Result<Vec<RevisionId>, EngineError> {
        let mut revisions = Vec::new();
        let mut failed = None;
        for payload in payloads {
            match self.insert_legacy_unsynced(scope, payload) {
                Ok(revision) => revisions.push(revision),
                Err(err) => {
                    failed = Some(err);
                    break;
                }
            }
        }
        if self.embedded() && !revisions.is_empty() {
            self.checkpoint()?;
        }
        match failed {
            Some(err) => Err(err),
            None => Ok(revisions),
        }
    }

    fn insert_legacy_unsynced(
        &self,
        scope: SpaceId,
        payload: Vec<u8>,
    ) -> Result<RevisionId, EngineError> {
        let revision = self.watermarks.allocate();
        let claim = Claim::new(NodeId::generate(), revision, scope, Kind::new("member"))
            .with_payload(payload);
        let snapshot = self.catalog.snapshot();
        if let Err(err) = validate_claim(&claim, &snapshot) {
            self.watermarks.retire_failed(revision, err.to_string());
            return Err(err.into());
        }
        let indexed = claim.clone();
        let gate = self.embedded_commit_gate();
        if let Err(err) = self.publish_intent(std::slice::from_ref(&indexed)) {
            self.watermarks.retire_failed(revision, err.to_string());
            return Err(err);
        }
        self.watermarks.retire(revision);
        self.watermarks.note_legacy_revision(revision)?;
        self.record_commit(
            SessionId(0),
            revision,
            revision,
            std::slice::from_ref(&indexed),
        )?;
        drop(gate);
        self.after_commit()?;
        Ok(revision)
    }

    /// The indexes the live recipes ask for (D-050-56).
    pub fn index_plan(&self) -> Arc<crate::index_recipe::IndexPlan> {
        self.index_plan.load_full()
    }

    /// Whether `tag` has tag index rows. A tag without them is still found
    /// by `find_by_tag`, by a scan of the live rows (D-050-56).
    pub fn tag_indexed(&self, tag: TagId) -> bool {
        self.view_filters.load().tags.contains(&tag)
    }

    /// Whether `scope` has id sets. A scope without them is still answered
    /// by a scan of the revision rows (D-050-57).
    pub fn scope_indexed(&self, scope: SpaceId) -> bool {
        self.view_filters.load().scopes.contains(&scope)
    }

    /// Whether `container`'s chart is kept. A chart that is not is built
    /// from its place claims when read (D-050-57).
    pub fn chart_indexed(&self, container: NodeId) -> bool {
        self.index_plan.load().charts.contains(&container)
    }

    /// How far the indexes are behind the declared plan (D-050-57).
    pub fn index_status(&self) -> IndexStatus {
        self.plan_status.snapshot()
    }

    /// Wait until the indexes are built under the plan declared so far.
    /// Reads are correct before then, only slower: a part of the plan that
    /// is not built yet is answered by a scan. `IndexLag` if `timeout`
    /// passes first; the error of a failed rebuild if one failed.
    pub fn wait_index_plan(&self, timeout: Duration) -> Result<(), EngineError> {
        self.plan_status.wait(timeout)
    }

    /// Open: build every index under the plan the ledger declares, before
    /// the database is handed out.
    fn open_indexes(&self, threads: usize) -> Result<(), EngineError> {
        let views = self.routed_views();
        let names = self.system_kind_names();
        let gathered = crate::index::gather(&views, names, threads);
        self.open_scope_commits(&gathered, threads)?;
        {
            let mut recipes = self.recipes.lock().unwrap_or_else(|p| p.into_inner());
            let found = crate::parallel::map(threads, views.all().iter().collect(), |view| {
                let recipe = |kind: &Kind| names.is(kind.as_str(), SystemKind::IndexRecipe);
                let mut found = view.system_claims(recipe);
                found.retain(|claim| {
                    let latest = view.latest_meta(claim.id());
                    latest.is_some_and(|latest| latest.revision() == claim.revision())
                });
                found
            });
            for latest in found.into_iter().flatten() {
                recipes.insert(latest.id(), latest);
            }
        }
        let plan = self.plan_from_recipes();
        let filters = plan.view_filters();
        if *self.view_filters.load_full() != filters {
            self.view_filters.store(Arc::new(filters.clone()));
            for shard in &self.layout().shards {
                shard.reindex()?;
            }
        }
        crate::index_recipe::write_cached_filters(&self.root, &filters)?;
        let done = self.indexes.start_rebuild(
            crate::index::RebuildSource::Gathered(gathered),
            Some(plan.derive_plan()),
        );
        done.recv()
            .expect("derivation thread stopped before the rebuild was applied");
        self.index_plan.store(Arc::new(plan));
        self.indexes.persist_floor(&self.root)?;
        Ok(())
    }

    fn plan_from_recipes(&self) -> crate::index_recipe::IndexPlan {
        plan_from(&self.recipes, &self.undeclared_reverse)
    }

    /// A commit published an index recipe: wake the plan worker, which
    /// settles the plan in the background (D-050-57). The commit returns at
    /// once. In replicated mode commits do not take the commit gate the
    /// worker needs, so the plan is settled at the next open instead.
    fn after_commit(&self) -> Result<(), EngineError> {
        if !self.plan_dirty.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        if !self.embedded() {
            return Ok(());
        }
        let mut worker = self.plan_worker.lock().unwrap_or_else(|p| p.into_inner());
        if worker.is_none() {
            let ctx = PlanWorker {
                root: self.root.clone(),
                commit_gate: Arc::clone(&self.commit_gate),
                layout: Arc::clone(&self.layout),
                indexes: self.indexes.handle(),
                view_filters: Arc::clone(&self.view_filters),
                index_plan: Arc::clone(&self.index_plan),
                recipes: Arc::clone(&self.recipes),
                undeclared_reverse: self.undeclared_reverse.clone(),
                status: Arc::clone(&self.plan_status),
            };
            let (tx, rx) = std::sync::mpsc::channel();
            let join = std::thread::Builder::new()
                .name("index-plan".into())
                .spawn(move || ctx.run(rx))?;
            *worker = Some((tx, join));
        }
        let epoch = self.plan_status.declare();
        if let Some((tx, _)) = worker.as_ref() {
            let _ = tx.send(epoch);
        }
        Ok(())
    }

    fn note_indexed(&self, claims: &[Claim]) -> Result<(), EngineError> {
        // Derivation runs behind the commit; a read waits for its own cut.
        self.indexes.admit(claims);
        let mut recipes = claims
            .iter()
            .filter(|claim| {
                self.system_kind_names()
                    .is(claim.kind().as_str(), SystemKind::IndexRecipe)
            })
            .peekable();
        if recipes.peek().is_some() {
            let mut registry = self.recipes.lock().unwrap_or_else(|p| p.into_inner());
            for claim in recipes {
                let newer = registry
                    .get(&claim.id())
                    .is_none_or(|old| !self.claim_order.is_newer(old.revision(), claim.revision()));
                if newer {
                    registry.insert(claim.id(), claim.clone());
                }
            }
            self.plan_dirty.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    /// Write every shard unpublished, then publish every view together.
    fn publish_intent(&self, claims: &[Claim]) -> Result<(), EngineError> {
        let layout = self.layout();
        if claims.is_empty() {
            return Ok(());
        }
        for claim in claims {
            self.watermarks
                .stamp_floor()
                .raise(claim.revision().stamp());
        }
        let mut by_shard: BTreeMap<usize, Vec<Claim>> = BTreeMap::new();
        for claim in claims {
            by_shard
                .entry(layout.router.route(claim.id()))
                .or_default()
                .push(claim.clone());
        }
        let token = self.next_hold.fetch_add(1, Ordering::Relaxed);
        if by_shard.len() == 1 && !self.fail_shard_hold.load(Ordering::SeqCst) {
            // Independent claims in one shard: one round trip to its I/O
            // thread instead of four, and no publish gate (D-050-49).
            let (index, batch) = by_shard.into_iter().next().expect("one shard");
            let result = layout.shards[index].commit_one(token, batch, !self.embedded())?;
            result.published?;
            if let Some(err) = result.seal_error {
                self.note_checkpoint_error(err);
            }
            self.note_indexed(claims)?;
            return Ok(());
        }
        // Each phase goes to every shard at once, and the next phase starts
        // only when every shard has answered, so the shards' I/O threads
        // work in parallel and the phases keep their order.
        let mut held = Vec::new();
        let mut failed: Option<std::io::Error> = None;
        let started: Vec<(usize, std::io::Result<crate::write_queue::Pending>)> = by_shard
            .into_iter()
            .map(|(index, batch)| (index, layout.shards[index].start_hold(token, batch)))
            .collect();
        for (index, pending) in started {
            match pending.and_then(crate::write_queue::Pending::wait) {
                Ok(()) => held.push(index),
                Err(err) => {
                    failed.get_or_insert(err);
                }
            }
        }
        if let Some(err) = failed {
            self.abort_held(token, &held);
            return Err(err.into());
        }
        if self.fail_shard_hold.swap(false, Ordering::SeqCst) {
            self.abort_held(token, &held);
            return Err(EngineError::Io(std::io::Error::other(
                "injected shard hold failure",
            )));
        }
        let sync_shards = !self.embedded();
        if let Err(err) = self.each_shard(&held, |shard| shard.start_flush(token, sync_shards)) {
            // Nothing is visible yet. Release every shard's batch so none
            // is left held for the life of the process.
            self.abort_held(token, &held);
            return Err(err.into());
        }
        {
            let _gate = if held.len() > 1 {
                note_lock(LockSite::Shared);
                Some(unwrap_write(&self.publish_gate))
            } else {
                None
            };
            // Publish only fails when a shard's I/O thread is gone. Every
            // shard that can show the intent does.
            self.each_shard(&held, |shard| shard.start_publish(token))?;
        }
        // The intent is already visible and durable through the WAL. A
        // failed seal leaves the tail as it was; report it, don't fail.
        if let Err(err) = self.each_shard(&held, ShardQueue::start_maybe_seal) {
            self.note_checkpoint_error(err);
        }
        self.note_indexed(claims)?;
        Ok(())
    }

    /// Send one command to each shard in `shards`, then wait for every
    /// answer. Returns the first error after all have answered.
    fn each_shard(
        &self,
        shards: &[usize],
        start: impl Fn(&ShardQueue) -> std::io::Result<crate::write_queue::Pending>,
    ) -> std::io::Result<()> {
        let layout = self.layout();
        let started: Vec<_> = shards
            .iter()
            .map(|index| start(&layout.shards[*index]))
            .collect();
        let mut failed = None;
        for pending in started {
            if let Err(err) = pending.and_then(crate::write_queue::Pending::wait) {
                failed.get_or_insert(err);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// One consistent picture of every shard's live view.
    ///
    /// Reads through it see each committed intent entirely or not at all,
    /// even across shards, and see the same state for as long as it is held.
    /// Separate `Database` calls each take their own picture.
    pub fn live_view(&self) -> LiveView {
        let layout = self.layout();
        let _gate = unwrap_read(&self.publish_gate);
        LiveView {
            router: Arc::clone(&layout.router),
            shards: layout.shards.iter().map(|shard| shard.view()).collect(),
            order: self.claim_order(),
        }
    }

    fn abort_held(&self, token: u64, held: &[usize]) {
        let layout = self.layout();
        for index in held {
            let _ = layout.shards[*index].abort_held(token);
        }
    }

    fn record_commit(
        &self,
        session: SessionId,
        first: RevisionId,
        last: RevisionId,
        claims: &[Claim],
    ) -> Result<(), EngineError> {
        let layout = self.layout();
        let scopes = crate::scope_commit::changed_scopes(claims, |claim, row| {
            let view = layout.shards[layout.router.route(claim.id())].view();
            if let Some(rows) = view.history(claim.id()) {
                for meta in rows.iter().rev() {
                    if !row(meta.revision(), meta.scope) {
                        break;
                    }
                }
            }
        });
        let order = unwrap_lock(&self.commit_order);
        let vector = self.watermarks.capture_version_vector();
        let commit = Arc::new(ScopeCommit {
            session,
            revision: last,
            vector: vector.clone(),
        });
        let mut latest = ScopeCommits::clone(&self.scope_commits.load());
        for scope in scopes {
            latest.insert(scope, Arc::clone(&commit));
        }
        self.scope_commits.store(Arc::new(latest));
        let record = CommitRecord {
            session,
            first,
            last,
            vector,
        };
        if self.embedded() {
            // The WAL is the durability boundary and recovery rebuilds a
            // lagging commits.bin, so an embedded commit does not wait for
            // the unsynced append (D-050-49). A failure is picked up at the
            // next checkpoint, as a failed synchronous append was.
            self.commits.append_queued(record)?;
        } else {
            let pending = self.commits.start_append(record, true)?;
            drop(order);
            pending.wait()?;
        }
        Ok(())
    }

    /// The last commit that changed `scope`: one that wrote a claim in it,
    /// or moved an id out of it. `None` if nothing has ever been written
    /// there.
    ///
    /// Equal values mean the scope has not changed, also across a reopen
    /// and with other writers. A commit is counted when it returns, and can
    /// be readable just before, so take this first and derive after, or
    /// derive at [`ScopeCommit::cut`]. After a crash, or in a ledger from
    /// before the commit log, the value may differ with no change; it is
    /// never equal when there was one.
    pub fn last_commit(&self, scope: SpaceId) -> Option<ScopeCommit> {
        self.scope_commits
            .load()
            .get(&scope)
            .map(|commit| ScopeCommit::clone(commit))
    }

    /// Open: work out the last commit of each scope again.
    fn open_scope_commits(
        &self,
        gathered: &crate::index::Gathered,
        threads: usize,
    ) -> Result<(), EngineError> {
        let spans = self.commits.spans()?;
        let saved = gathered.saved.iter();
        let bases: Vec<_> = saved.flat_map(|saved| saved.bases()).collect();
        let rebuilt = crate::scope_commit::rebuild(&gathered.runs, &bases, &spans, threads);
        let mut wanted: Vec<usize> = rebuilt.records.values().copied().collect();
        wanted.sort_unstable();
        wanted.dedup();
        let vectors = self.commits.vectors_at(wanted.clone())?;
        let commits: HashMap<usize, Arc<ScopeCommit>> = wanted
            .into_iter()
            .zip(vectors)
            .map(|(record, vector)| {
                let (session, _, revision) = spans[record];
                let commit = ScopeCommit {
                    session,
                    revision,
                    vector,
                };
                (record, Arc::new(commit))
            })
            .collect();
        let mut latest: ScopeCommits = rebuilt
            .records
            .into_iter()
            .map(|(scope, record)| (scope, Arc::clone(&commits[&record])))
            .collect();
        for (scope, (revision, session)) in rebuilt.unrecorded {
            let commit = ScopeCommit {
                session,
                revision,
                vector: self.watermarks.capture_version_vector(),
            };
            latest.insert(scope, Arc::new(commit));
        }
        self.scope_commits.store(Arc::new(latest));
        Ok(())
    }

    pub fn cut_for_revision(
        &self,
        session: SessionId,
        revision: RevisionId,
    ) -> Result<SealedCut, EngineError> {
        let record = self
            .commits
            .find(session, revision)
            .ok_or(EngineError::CommitNotRecorded { session, revision })?;
        Ok(SealedCut::from_vector(record.vector))
    }

    pub fn record_error(
        &self,
        session: &WriteSession,
        record: OperationErrorRecord,
    ) -> Result<NodeId, EngineError> {
        let id = NodeId::generate();
        let claim = Claim::new(
            id,
            RevisionId::ZERO,
            ERROR_SCOPE,
            self.system_kind_names().kind_for(SystemKind::Error),
        )
        .with_payload(encode_error_record(&record));
        self.append_claim(session, claim, IntentOperationKind::General)?;
        Ok(id)
    }

    pub fn resolve_error(
        &self,
        session: &WriteSession,
        id: NodeId,
    ) -> Result<RevisionId, EngineError> {
        let claim = Claim::new(
            id,
            RevisionId::ZERO,
            ERROR_SCOPE,
            self.system_kind_names().kind_for(SystemKind::Error),
        )
        .with_tombstone(true);
        self.append_claim(session, claim, IntentOperationKind::General)
    }

    /// Latest live revision of each id in `scope`. A tombstone hides the id.
    pub fn query(&self, scope: SpaceId) -> Vec<Claim> {
        self.live_view().query(scope)
    }

    /// Every non-tombstone revision in `scope`, including superseded ones.
    pub fn query_revisions(&self, scope: SpaceId) -> Vec<Claim> {
        let layout = self.layout();
        let mut out = Vec::new();
        for shard in &layout.shards {
            for claim in shard.snapshot() {
                if claim.scope() == scope && !claim.tombstone() {
                    out.push(claim);
                }
            }
        }
        self.sort_by_id(&mut out);
        out
    }

    pub fn fetch_latest(&self, id: NodeId, view: ReadView<'_>) -> Option<Claim> {
        let claim = self.latest_admitted(id, view)?;
        if claim.tombstone() { None } else { Some(claim) }
    }

    pub fn presence_in(&self, id: NodeId, view: ReadView<'_>) -> crate::presence::Presence {
        crate::presence::latest_presence(self.latest_admitted(id, view))
    }

    pub fn revision_count(&self, id: NodeId, view: ReadView<'_>, since_tombstone: bool) -> u64 {
        let layout = self.layout();
        match view {
            ReadView::Live => {
                let index = layout.router.route(id);
                let (total, since) = layout.shards[index].view().revision_counts(id);
                if since_tombstone { since } else { total }
            }
            ReadView::Sealed(cut) => {
                let index = layout.router.route(id);
                let shard = layout.shards[index].view();
                let Some(history) = shard.history(id) else {
                    return 0;
                };
                let admitted: Vec<_> = history
                    .iter()
                    .filter(|meta| cut.admits_revision(meta.session(), meta.revision()))
                    .collect();
                if since_tombstone {
                    admitted
                        .iter()
                        .rev()
                        .take_while(|meta| !meta.tombstone())
                        .count() as u64
                } else {
                    admitted.len() as u64
                }
            }
            ReadView::Branch(branch) => {
                let base = ReadView::Sealed(branch.base());
                let own = branch.revisions(id);
                match own.iter().rposition(Claim::tombstone) {
                    Some(at) if since_tombstone => (own.len() - at - 1) as u64,
                    _ => own.len() as u64 + self.revision_count(id, base, since_tombstone),
                }
            }
        }
    }

    pub fn live_ids(&self, scope: SpaceId, kind: Option<&Kind>, view: ReadView<'_>) -> Vec<NodeId> {
        let layout = self.layout();
        let mut ids = Vec::new();
        match view {
            ReadView::Live => return self.live_view().live_ids(scope, kind),
            ReadView::Branch(branch) => {
                let base = self.live_ids(scope, kind, ReadView::Sealed(branch.base()));
                return branch.over(base, |claim| {
                    claim.scope() == scope && kind.is_none_or(|wanted| claim.kind() == wanted)
                });
            }
            ReadView::Sealed(cut) => {
                for shard in &layout.shards {
                    let loaded = shard.view();
                    let set = loaded.ids_in(scope);
                    for id in &set {
                        let Some(meta) = latest_admitted_meta(&loaded, *id, |session, revision| {
                            cut.admits_revision(session, revision)
                        }) else {
                            continue;
                        };
                        if !meta.tombstone()
                            && meta.scope == scope
                            && kind.is_none_or(|wanted| &meta.kind == wanted)
                        {
                            ids.push(*id);
                        }
                    }
                }
            }
        }
        ids.sort();
        ids.dedup();
        ids
    }

    pub fn find_by_tag(
        &self,
        scope: SpaceId,
        kind: Option<&Kind>,
        tag: TagId,
        value: u64,
        view: ReadView<'_>,
    ) -> Vec<NodeId> {
        let layout = self.layout();
        let mut ids = Vec::new();
        match view {
            ReadView::Live => return self.live_view().find_by_tag(scope, kind, tag, value),
            ReadView::Branch(branch) => {
                let base = ReadView::Sealed(branch.base());
                let base = self.find_by_tag(scope, kind, tag, value, base);
                return branch.over(base, |claim| {
                    claim.scope() == scope
                        && kind.is_none_or(|wanted| claim.kind() == wanted)
                        && claim.tags().get(tag) == Some(value)
                });
            }
            ReadView::Sealed(cut) => {
                for shard in &layout.shards {
                    let loaded = shard.view();
                    let set = loaded.ids_in(scope);
                    for id in &set {
                        let Some(meta) = latest_admitted_meta(&loaded, *id, |session, revision| {
                            cut.admits_revision(session, revision)
                        }) else {
                            continue;
                        };
                        if meta.tombstone()
                            || meta.scope != scope
                            || kind.is_some_and(|wanted| &meta.kind != wanted)
                        {
                            continue;
                        }
                        // The row carries the tags: no claim body is read.
                        let tagged = meta.tags.get(tag) == Some(value);
                        if tagged {
                            ids.push(*id);
                        }
                    }
                }
            }
        }
        ids.sort();
        ids.dedup();
        ids
    }

    /// Every revision of `id` `view` admits, tombstones included, oldest
    /// first. On a branch, main's come before the branch's own.
    pub(crate) fn revisions_in(&self, id: NodeId, view: ReadView<'_>) -> Vec<Claim> {
        let mut claims = self.claims_for(id);
        let own = match view {
            ReadView::Live => &[],
            ReadView::Sealed(cut) => {
                claims.retain(|claim| cut.admits(claim));
                &[][..]
            }
            ReadView::Branch(branch) => {
                claims.retain(|claim| branch.base().admits(claim));
                branch.revisions(id)
            }
        };
        claims.extend_from_slice(own);
        claims
    }

    /// Revisions of `id` since the last tombstone, oldest first.
    pub fn history(&self, id: NodeId, view: ReadView<'_>) -> Vec<Claim> {
        let mut claims = self.revisions_in(id, view);
        if let Some(at) = claims.iter().rposition(Claim::tombstone) {
            claims.split_off(at + 1)
        } else {
            claims
        }
    }

    /// The latest revision of `id` that carried `tag` = `value`, going back
    /// to its last burial as [`Self::history`] does. Older revisions are
    /// passed over by their tags; only the answer's claim is read
    /// (D-050-69).
    pub fn revision_where(
        &self,
        id: NodeId,
        tag: TagId,
        value: u64,
        view: ReadView<'_>,
    ) -> Option<Claim> {
        self.history_rev_tagged(id, view, Some((tag, value))).next()
    }

    /// [`Self::history`] from the newest revision back, reading each claim
    /// when it is asked for.
    pub fn history_rev(
        &self,
        id: NodeId,
        view: ReadView<'_>,
    ) -> impl Iterator<Item = Claim> + use<> {
        self.history_rev_tagged(id, view, None)
    }

    fn history_rev_tagged(
        &self,
        id: NodeId,
        view: ReadView<'_>,
        tagged: Option<(TagId, u64)>,
    ) -> impl Iterator<Item = Claim> + use<> {
        let own = match view {
            ReadView::Branch(branch) => branch.revisions(id),
            _ => &[],
        };
        let buried = own.iter().rposition(Claim::tombstone);
        let own: Vec<Claim> = own[buried.map_or(0, |at| at + 1)..]
            .iter()
            .rev()
            .filter(|claim| tagged.is_none_or(|(tag, value)| claim.tags().get(tag) == Some(value)))
            .cloned()
            .collect();
        let layout = self.layout();
        let shard = layout.shards[layout.router.route(id)].view();
        let rows = shard.history(id).filter(|_| buried.is_none());
        let revisions: Vec<RevisionId> = rows
            .iter()
            .flat_map(|rows| rows.iter().rev())
            .filter(|meta| match view {
                ReadView::Live => true,
                ReadView::Sealed(cut) => cut.admits_revision(meta.session(), meta.revision()),
                ReadView::Branch(branch) => branch
                    .base()
                    .admits_revision(meta.session(), meta.revision()),
            })
            .take_while(|meta| !meta.tombstone())
            .filter(|meta| tagged.is_none_or(|tag| meta.tags.get(tag.0) == Some(tag.1)))
            .map(|meta| meta.revision())
            .collect();
        own.into_iter().chain(
            revisions
                .into_iter()
                .filter_map(move |revision| claim_at(&shard, id, revision)),
        )
    }

    fn latest_in_scope(
        &self,
        scope: SpaceId,
        admit: impl Fn(SessionId, RevisionId) -> bool,
    ) -> Vec<Claim> {
        let layout = self.layout();
        let mut out = Vec::new();
        for shard in &layout.shards {
            let loaded = shard.view();
            let set = loaded.ids_in(scope);
            let mut keys = Vec::new();
            for id in &set {
                let Some(meta) = latest_admitted_meta(&loaded, *id, &admit) else {
                    continue;
                };
                if meta.tombstone() || meta.scope != scope {
                    continue;
                }
                keys.push((*id, meta.revision()));
            }
            // One decode per page touched, not one per id (D-050-51).
            out.extend(claims_at(&loaded, &keys));
        }
        self.sort_by_id(&mut out);
        out
    }

    pub(crate) fn latest_admitted(&self, id: NodeId, view: ReadView<'_>) -> Option<Claim> {
        let view = match view {
            ReadView::Branch(branch) => match branch.revisions(id).last() {
                Some(own) => return Some(own.clone()),
                None => ReadView::Sealed(branch.base()),
            },
            other => other,
        };
        let layout = self.layout();
        let index = layout.router.route(id);
        let loaded = layout.shards[index].view();
        match view {
            ReadView::Live => latest_claim(&loaded, id),
            ReadView::Sealed(cut) => {
                let meta = latest_admitted_meta(&loaded, id, |session, revision| {
                    cut.admits_revision(session, revision)
                })?;
                claim_at(&loaded, id, meta.revision())
            }
            ReadView::Branch(_) => unreachable!("read at its base above"),
        }
    }

    /// The scope of the newest revision of `id`, a tombstone included.
    #[cfg(feature = "server")]
    pub(crate) fn latest_scope(&self, id: NodeId) -> Option<SpaceId> {
        let layout = self.layout();
        let view = layout.shards[layout.router.route(id)].view();
        view.latest_meta(id).map(|meta| meta.scope)
    }

    pub fn query_operation_errors(&self, source: SpaceId) -> Vec<OperationErrorRecord> {
        let names = self.system_kind_names();
        let layout = self.layout();
        let mut latest: BTreeMap<NodeId, Claim> = BTreeMap::new();
        for shard in &layout.shards {
            for claim in shard.snapshot() {
                if !names.is(claim.kind().as_str(), SystemKind::Error) {
                    continue;
                }
                latest
                    .entry(claim.id())
                    .and_modify(|current| {
                        if self
                            .claim_order
                            .is_newer(claim.revision(), current.revision())
                        {
                            *current = claim.clone();
                        }
                    })
                    .or_insert(claim);
            }
        }
        let mut out = Vec::new();
        for claim in latest.values() {
            if claim.tombstone() {
                continue;
            }
            if let Ok(record) = decode_error_record(claim.payload()) {
                if record.source_space == source {
                    out.push(record);
                }
            }
        }
        out
    }

    pub fn read(&self) -> ReadTxn<'_> {
        ReadTxn {
            db: self,
            vector: self.watermarks.capture_version_vector(),
        }
    }

    pub fn capture_version_vector(&self) -> VersionVector {
        self.watermarks.capture_version_vector()
    }

    pub fn stable_for_session(&self, session: SessionId) -> RevisionId {
        self.watermarks.stable_for(session)
    }

    pub fn stable_revision(&self) -> RevisionId {
        self.watermarks.stable_revision()
    }

    pub fn quarantined_session_wals(&self) -> BTreeMap<u32, String> {
        self.store.quarantined()
    }

    /// Blocks that failed to read at open (bad magic, a count past the
    /// file's bytes, a checksum mismatch), by shard and block number, with
    /// the reason. Their claims are not visible; the files are kept for
    /// recovery by hand, and new blocks are numbered past them.
    pub fn quarantined_blocks(&self) -> &[(crate::block::BlockId, String)] {
        &self.quarantined_blocks
    }

    /// What the sealed-block cache holds and how often reads missed it
    /// (D-050-51).
    pub fn block_cache_stats(&self) -> crate::block_cache::BlockCacheStats {
        self.block_cache.stats()
    }

    /// Session WALs that recovery replayed only up to a torn frame, with
    /// the reason. The commit in flight at the crash is the one lost; a
    /// copy of each log as found is kept as `sessions/{id}.wal.torn`.
    pub fn torn_session_wals(&self) -> BTreeMap<u32, String> {
        self.store.torn()
    }

    pub fn mark_session_wal_sealed(
        &self,
        session: SessionId,
        through: RevisionId,
    ) -> Result<(), EngineError> {
        Ok(self.store.mark_sealed(session, through)?)
    }

    pub fn mark_session_wal_collision_evaluated_through(
        &self,
        session: SessionId,
        through: RevisionId,
    ) -> Result<(), EngineError> {
        Ok(self.store.mark_collision(session, through)?)
    }

    pub fn mark_session_wal_replication_confirmed_through(
        &self,
        session: SessionId,
        through: RevisionId,
    ) -> Result<(), EngineError> {
        Ok(self.store.mark_replication(session, through)?)
    }

    /// `Ok(false)` until sealed, replication, and collision all cover the
    /// session high-water, or while that session's writer is still open.
    /// Embedded replication is certified by policy. Embedded `commit` records
    /// the sealed and collision marks itself.
    pub fn retire_session_wal(&self, session: SessionId) -> Result<bool, EngineError> {
        Ok(self.store.try_retire(session)?)
    }

    pub fn stamp_span(
        &self,
        session: &WriteSession,
        count: u64,
    ) -> Result<RevisionRange, EngineError> {
        Ok(session.stamp_n(count)?)
    }

    /// Turns feed keys into claims through the shard views, for the feed
    /// index, which keeps keys only (D-050-51).
    pub(crate) fn feed_resolver(&self) -> FeedResolver {
        FeedResolver {
            layout: Arc::clone(&self.layout),
        }
    }

    /// Every shard's published view, loaded one after another.
    pub(crate) fn shard_views(&self) -> Vec<Arc<crate::shard_view::ShardView>> {
        let layout = self.layout();
        layout.shards.iter().map(|shard| shard.view()).collect()
    }

    /// Every shard's view, with the router that says which holds an id.
    pub(crate) fn routed_views(&self) -> ShardViews {
        ShardViews::of_layout(&self.layout())
    }

    fn all_claims(&self) -> Vec<Claim> {
        let layout = self.layout();
        layout
            .shards
            .iter()
            .flat_map(|shard| shard.snapshot())
            .collect()
    }
}

/// Writes a split's two children as sealed blocks, newest claims first.
struct SplitWriter {
    root: DbRoot,
    ids: [u16; 2],
    next_local: [u64; 2],
    pending: [Vec<Claim>; 2],
}

impl SplitWriter {
    fn new(root: &(impl Root + ?Sized), low: u16, high: u16) -> std::io::Result<Self> {
        for child in [low, high] {
            // Left over from a split that crashed before its commit.
            crate::reshard::clear_shard_files(root, child)?;
        }
        Ok(Self {
            root: DbRoot::of(root),
            ids: [low, high],
            next_local: [1, 1],
            pending: [Vec::new(), Vec::new()],
        })
    }

    fn add(
        &mut self,
        claim: &Claim,
        seen: &mut std::collections::HashSet<(NodeId, RevisionId)>,
        high: impl Fn(NodeId) -> bool,
    ) {
        // Newest first, so a claim a crashed compaction left twice is
        // taken once (D-050-30).
        if seen.insert(claim.residence_key()) {
            self.pending[usize::from(high(claim.id()))].push(claim.clone());
        }
    }

    fn add_block(
        &mut self,
        block: &crate::block::SealedBlock,
        seen: &mut std::collections::HashSet<(NodeId, RevisionId)>,
        high: impl Fn(NodeId) -> bool,
    ) -> std::io::Result<()> {
        let decoded = block.decoded();
        for claim in decoded.claims() {
            self.add(claim, seen, &high);
        }
        for side in 0..2 {
            if self.pending[side].len() >= crate::reshard::SPLIT_BLOCK_CLAIMS {
                self.write(side)?;
            }
        }
        Ok(())
    }

    fn write(&mut self, side: usize) -> std::io::Result<()> {
        let claims = std::mem::take(&mut self.pending[side]);
        if claims.is_empty() {
            return Ok(());
        }
        let block = crate::block::SealedBlock::seal(self.ids[side], self.next_local[side], claims);
        self.next_local[side] += 1;
        crate::block_codec::write_block_in(&self.root, &block)?;
        Ok(())
    }

    fn finish_chunks(&mut self) -> std::io::Result<()> {
        self.write(0)?;
        self.write(1)
    }
}

/// Which shard holds which ids, and the shard queues in router order.
pub(crate) struct Layout {
    pub(crate) router: Arc<Router>,
    pub(crate) shards: Vec<Arc<ShardQueue>>,
}

/// The shard views at one moment, looked up by id.
pub(crate) struct ShardViews {
    router: Arc<Router>,
    views: Vec<Arc<crate::shard_view::ShardView>>,
}

impl ShardViews {
    fn of_layout(layout: &Layout) -> Self {
        Self {
            router: Arc::clone(&layout.router),
            views: layout.shards.iter().map(|shard| shard.view()).collect(),
        }
    }

    pub(crate) fn of(&self, id: NodeId) -> &crate::shard_view::ShardView {
        &self.views[self.router.route(id)]
    }

    pub(crate) fn all(&self) -> &[Arc<crate::shard_view::ShardView>] {
        &self.views
    }

    /// The rows of the views' blocks that have catalogues.
    pub(crate) fn saved(&self) -> Option<Arc<crate::saved::Saved>> {
        let bases = self.views.iter().map(|view| view.base().cloned());
        crate::saved::Saved::new(Arc::clone(&self.router), bases.collect())
    }
}

/// Lets the index workers look at the shard views. Weak, so a worker does not
/// keep the shards of a closed database.
pub(crate) struct ViewSource(std::sync::Weak<arc_swap::ArcSwap<Layout>>);

impl ViewSource {
    pub(crate) fn load(&self) -> Option<ShardViews> {
        let layout = self.0.upgrade()?.load_full();
        Some(ShardViews::of_layout(&layout))
    }
}

/// Resolves feed keys to claims. Cheap to clone; a feed stream keeps one.
#[derive(Clone)]
pub(crate) struct FeedResolver {
    layout: Arc<arc_swap::ArcSwap<Layout>>,
}

impl FeedResolver {
    /// The keys `filter` passes, from the revision rows alone.
    pub(crate) fn passing(
        &self,
        mut keys: Vec<crate::index::feed::FeedEntry>,
        filter: &crate::feed::FeedFilter,
    ) -> Vec<crate::index::feed::FeedEntry> {
        let layout = self.layout.load_full();
        let views: Vec<_> = layout.shards.iter().map(|shard| shard.view()).collect();
        keys.retain(|key| {
            let Some(rows) = views[layout.router.route(key.id)].history(key.id) else {
                return false;
            };
            [rows.find(key.revision), rows.before(key.revision)]
                .into_iter()
                .flatten()
                .any(|meta| filter.passes(meta.scope, &meta.kind))
        });
        keys
    }

    /// The claims `keys` name, in `(session, revision)` order, which is
    /// feed order. Each shard's keys are read in one pass, so a block is
    /// decoded once however many of its claims the keys name.
    pub(crate) fn resolve(&self, keys: &[crate::index::feed::FeedEntry]) -> Vec<Claim> {
        let layout = self.layout.load_full();
        let count = layout.shards.len();
        let mut by_shard: Vec<Vec<(NodeId, RevisionId)>> = vec![Vec::new(); count];
        for key in keys {
            by_shard[layout.router.route(key.id)].push((key.id, key.revision));
        }
        let mut out = Vec::with_capacity(keys.len());
        for (shard, keys) in layout.shards.iter().zip(by_shard) {
            if !keys.is_empty() {
                out.extend(claims_at(&shard.view(), &keys));
            }
        }
        debug_assert_eq!(out.len(), keys.len(), "every feed key names a stored claim");
        out.sort_by_key(|claim| (claim.session().0, claim.revision()));
        out
    }
}

/// Every shard's live view, loaded together by [`Database::live_view`].
///
/// A held `LiveView` keeps its picture: later commits do not change it.
#[derive(Clone)]
pub struct LiveView {
    router: Arc<Router>,
    shards: Vec<std::sync::Arc<crate::shard_view::ShardView>>,
    order: ClaimOrder,
}

impl LiveView {
    fn shard(&self, id: NodeId) -> &crate::shard_view::ShardView {
        &self.shards[self.router.route(id)]
    }

    /// Latest live revision of `id`. `None` merges silent and buried; use
    /// [`Self::presence`] to tell them apart.
    pub fn fetch_latest(&self, id: NodeId) -> Option<Claim> {
        let shard = self.shard(id);
        if shard.latest_meta(id)?.tombstone() {
            return None;
        }
        latest_claim(shard, id)
    }

    /// Silent, buried or present for `id` in this picture.
    pub fn presence(&self, id: NodeId) -> crate::presence::Presence {
        crate::presence::latest_presence(latest_claim(self.shard(id), id))
    }

    /// Every stored revision of `id`, oldest first.
    pub fn fetch(&self, id: NodeId) -> Vec<Claim> {
        let mut claims = crate::shard_view::claims_for(self.shard(id), id);
        self.order.sort_by(&mut claims, Claim::revision);
        claims
    }

    /// Revisions of `id` since the last tombstone, oldest first.
    pub fn history(&self, id: NodeId) -> Vec<Claim> {
        let mut claims = self.fetch(id);
        if let Some(at) = claims.iter().rposition(Claim::tombstone) {
            claims.split_off(at + 1)
        } else {
            claims
        }
    }

    /// Live ids in `scope`, optionally of one kind, sorted.
    pub fn live_ids(&self, scope: SpaceId, kind: Option<&Kind>) -> Vec<NodeId> {
        let mut ids = Vec::new();
        for loaded in &self.shards {
            let set = loaded.live_in(scope);
            for id in &set {
                if kind.is_none_or(|wanted| {
                    loaded
                        .latest_meta(*id)
                        .is_some_and(|meta| &meta.kind == wanted)
                }) {
                    ids.push(*id);
                }
            }
        }
        ids.sort();
        ids.dedup();
        ids
    }

    /// Live ids in `scope` whose latest revision has `tag` = `value`, sorted.
    pub fn find_by_tag(
        &self,
        scope: SpaceId,
        kind: Option<&Kind>,
        tag: TagId,
        value: u64,
    ) -> Vec<NodeId> {
        let key = TagIndexKey { scope, tag, value };
        let mut ids = Vec::new();
        for loaded in &self.shards {
            if !loaded.filters.tags.contains(&tag) {
                // No declared index has rows for this tag: the revision
                // rows carry each id's tags, so scan them (D-050-56).
                for id in &loaded.live_in(scope) {
                    let Some(meta) = loaded.latest_meta(*id) else {
                        continue;
                    };
                    if !meta.tombstone()
                        && meta.scope == scope
                        && kind.is_none_or(|wanted| &meta.kind == wanted)
                        && meta.tags.get(tag) == Some(value)
                    {
                        ids.push(*id);
                    }
                }
                continue;
            }
            for id in &loaded.tag_ids(&key) {
                if kind.is_none_or(|wanted| {
                    loaded
                        .latest_meta(*id)
                        .is_some_and(|meta| &meta.kind == wanted)
                }) {
                    ids.push(*id);
                }
            }
        }
        ids.sort();
        ids.dedup();
        ids
    }

    /// Latest live revision of each id in `scope`, id order.
    pub fn query(&self, scope: SpaceId) -> Vec<Claim> {
        let mut out = Vec::new();
        for loaded in &self.shards {
            let keys: Vec<(NodeId, RevisionId)> = loaded
                .live_in(scope)
                .iter()
                .filter_map(|id| {
                    let meta = loaded.latest_meta(*id)?;
                    (!meta.tombstone()).then_some((*id, meta.revision()))
                })
                .collect();
            // One decode per page touched, not one per id (D-050-51).
            out.extend(claims_at(loaded, &keys));
        }
        out.sort_by_key(Claim::id);
        out.dedup_by_key(|claim| claim.id());
        out
    }
}

/// Session logs a commit deletes once a checkpoint covers them (D-050-77).
/// A commit leaves at most one behind, so the queue shrinks.
const COVERED_LOGS_PER_COMMIT: usize = 2;

/// Bytes of finished session logs a commit reads before they can be deleted,
/// besides twice what it wrote itself. That is more than commits add.
const COVERED_BYTES_PER_COMMIT: u64 = 64 * 1024;

/// The block cache of a database with saved catalogues that names no size.
const CATALOGUE_CACHE: u64 = 256 * 1024 * 1024;

impl Drop for Database {
    fn drop(&mut self) {
        // Stop the plan worker first: it queues rebuilds on the indexes.
        let worker = self
            .plan_worker
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some((tx, join)) = worker {
            drop(tx);
            let _ = join.join();
        }
        if self.view_filters.catalogue() && !self.fail_checkpoint.load(Ordering::SeqCst) {
            // The next open reads every claim that is still in a log. After
            // a burst that is several blocks' worth (D-050-88).
            let layout = self.layout();
            let all: Vec<usize> = (0..layout.shards.len()).collect();
            for shard in &layout.shards {
                let _ = shard.sync();
            }
            // A checkpoint may have been waiting for a quiet moment.
            self.pause_seals(false);
            let _ = self.each_shard(&all, ShardQueue::start_maybe_seal);
        }
        let _ = self.checkpoint();
        if let Some(window) = &self.window {
            let _ = window.stop();
        }
    }
}

impl ReadTxn<'_> {
    pub fn version_vector(&self) -> &VersionVector {
        &self.vector
    }

    pub fn query(&self, scope: SpaceId) -> Vec<Claim> {
        self.db
            .latest_in_scope(scope, |session, revision| self.visible(session, revision))
    }

    /// The repeatable cut of this read, at once.
    ///
    /// Everything it covers is already published, so there is nothing to
    /// wait for and nothing to fail: sealed index reads wait for the
    /// indexes themselves. It writes nothing. Under a durability window
    /// call [`Database::flush_durable`] if the cut must survive a crash.
    pub fn cut(&self) -> crate::sealed_cut::SealedCut {
        crate::sealed_cut::SealedCut::from_vector(self.vector.clone())
    }

    /// [`Self::cut`], after waiting for the indexes to cover it. Not a
    /// checkpoint (D-050-64).
    pub fn seal(&self, deadline: Duration) -> Result<crate::sealed_cut::SealedCut, EngineError> {
        crate::sealed_cut::seal_vector(self.db, &self.vector, deadline)
    }

    fn visible(&self, session: SessionId, revision: RevisionId) -> bool {
        self.vector
            .get(session)
            .is_some_and(|ceiling| revision <= ceiling)
    }
}

/// Physical space: what the database was allotted, what it uses, and the
/// void left (D-050-44).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpaceReport {
    /// `None` when the database has no capacity budget.
    pub allotted: Option<u64>,
    /// Bytes of every file under the database directory.
    pub used: u64,
}

impl SpaceReport {
    /// Allotted bytes that hold nothing yet. `None` when unbounded.
    pub fn void(&self) -> Option<u64> {
        self.allotted
            .map(|allotted| allotted.saturating_sub(self.used))
    }

    /// Used share of the allotment, from 0.0. `None` when unbounded or
    /// allotted is zero.
    pub fn fill_ratio(&self) -> Option<f64> {
        self.allotted
            .filter(|allotted| *allotted > 0)
            .map(|allotted| self.used as f64 / allotted as f64)
    }
}

fn directory_bytes(root: &(impl Root + ?Sized)) -> std::io::Result<u64> {
    let mut total = 0u64;
    let mut stack = vec![root.path().to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        for entry in entries {
            let entry = entry?;
            let meta = match entry.metadata() {
                Ok(meta) => meta,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            if meta.is_dir() {
                stack.push(entry.path());
            } else {
                total = total.saturating_add(meta.len());
            }
        }
    }
    Ok(total)
}

/// Declared and built plan generations (D-050-57). `declared` counts plan
/// changes committed; `built` is the last one the indexes reflect.
#[derive(Default)]
pub(crate) struct PlanStatus {
    state: Mutex<(u64, u64, Option<String>)>,
    changed: std::sync::Condvar,
}

/// See [`Database::index_status`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexStatus {
    /// Plan changes committed since open.
    pub declared: u64,
    /// The last of them the indexes are built under. Equal to `declared`
    /// when nothing is pending.
    pub built: u64,
    /// Why the last rebuild failed, if it did.
    pub error: Option<String>,
}

impl PlanStatus {
    fn declare(&self) -> u64 {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.0 += 1;
        state.0
    }

    fn finish(&self, epoch: u64, error: Option<String>) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.1 = state.1.max(epoch);
        state.2 = error;
        self.changed.notify_all();
    }

    fn snapshot(&self) -> IndexStatus {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        IndexStatus {
            declared: state.0,
            built: state.1,
            error: state.2.clone(),
        }
    }

    fn wait(&self, timeout: Duration) -> Result<(), EngineError> {
        let deadline = std::time::Instant::now() + timeout;
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            if let Some(error) = &state.2 {
                return Err(EngineError::Io(std::io::Error::other(error.clone())));
            }
            if state.1 >= state.0 {
                return Ok(());
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(EngineError::IndexLag);
            }
            state = self
                .changed
                .wait_timeout(state, deadline - now)
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
    }
}

fn plan_from(
    recipes: &Mutex<BTreeMap<NodeId, Claim>>,
    undeclared_reverse: &crate::options::ReverseIndex,
) -> crate::index_recipe::IndexPlan {
    let recipes = recipes.lock().unwrap_or_else(|p| p.into_inner());
    let live: Vec<crate::index_recipe::IndexRecipe> = recipes
        .values()
        .filter(|claim| !claim.tombstone())
        .filter_map(|claim| crate::index_recipe::IndexRecipe::decode(claim.payload()).ok())
        .collect();
    crate::index_recipe::IndexPlan::from_recipes(live.iter(), undeclared_reverse)
}

/// Settles plan changes off the commit path (D-050-57).
struct PlanWorker {
    root: DbRoot,
    commit_gate: Arc<RwLock<()>>,
    layout: Arc<arc_swap::ArcSwap<Layout>>,
    indexes: crate::index::IndexHandle,
    view_filters: crate::shard_view::ViewFilters,
    index_plan: Arc<arc_swap::ArcSwap<crate::index_recipe::IndexPlan>>,
    recipes: Arc<Mutex<BTreeMap<NodeId, Claim>>>,
    undeclared_reverse: crate::options::ReverseIndex,
    status: Arc<PlanStatus>,
}

impl PlanWorker {
    fn run(self, rx: std::sync::mpsc::Receiver<u64>) {
        while let Ok(mut epoch) = rx.recv() {
            // Several changes queued while the last one built: one rebuild
            // under the newest plan covers them all.
            while let Ok(newer) = rx.try_recv() {
                epoch = epoch.max(newer);
            }
            let error = self.settle().err().map(|err| err.to_string());
            self.status.finish(epoch, error);
        }
    }

    /// Switch to the plan the registry declares. Commits are held off only
    /// while the filters and the rebuild's place in the derivation queue
    /// are fixed, which takes no I/O. The rebuild itself, and the shard
    /// reindex, run with commits flowing: a commit after the switch is
    /// derived under the new plan, on top of the rebuild.
    fn settle(&self) -> Result<(), EngineError> {
        let gate = unwrap_write(&self.commit_gate);
        let plan = plan_from(&self.recipes, &self.undeclared_reverse);
        if **self.index_plan.load() == plan {
            return Ok(());
        }
        let layout = self.layout.load_full();
        let views = ShardViews::of_layout(&layout);
        let base = views.all().to_vec();
        let filters = plan.view_filters();
        let reindex = *self.view_filters.load_full() != filters;
        if reindex {
            self.view_filters.store(Arc::new(filters.clone()));
        }
        let done = self.indexes.start_rebuild(
            crate::index::RebuildSource::Views(views),
            Some(plan.derive_plan()),
        );
        self.index_plan.store(Arc::new(plan));
        drop(gate);
        if reindex {
            // Build each shard's new maps here, off the shard threads, from
            // the views taken under the gate; then each shard installs them,
            // replaying only the ids written since. Until it does, its view
            // still names the old filters, so a read of a newly declared tag
            // or scope scans instead of trusting rows not built yet.
            let filters = self.view_filters.load_full();
            let prepared: Vec<crate::shard_view::PreparedIndex> = std::thread::scope(|scope| {
                let builds: Vec<_> = base
                    .iter()
                    .map(|view| {
                        let filters = Arc::clone(&filters);
                        let spill = self.view_filters.spill();
                        scope.spawn(move || {
                            crate::shard_view::PreparedIndex::build(view, filters, spill)
                        })
                    })
                    .collect();
                builds
                    .into_iter()
                    .map(|build| build.join().expect("index build panicked"))
                    .collect()
            });
            let (garbage_tx, garbage) = std::sync::mpsc::channel();
            for (shard, prepared) in layout.shards.iter().zip(prepared) {
                shard.install(prepared, garbage_tx.clone())?;
            }
            drop(garbage_tx);
            // The replaced maps are freed here, not on the shard threads.
            drop(base);
            for old in garbage {
                drop(old);
            }
        }
        crate::index_recipe::write_cached_filters(&self.root, &filters)?;
        done.recv()
            .map_err(|_| EngineError::Io(std::io::Error::other("index workers stopped")))?;
        Ok(())
    }
}
