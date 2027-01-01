//! Storage-owned indexes. Rebuilt from claims. Not a reader registration list.
//!
//! Derivation runs on one global worker and a chosen number of incidence
//! partitions (D-050-47). The global worker sees every claim and keeps the
//! feed, the chart and the judgments. Incidence rows are routed by the node
//! they index, so every row naming node x lives in x's partition and
//! `incident(x)` reads that one partition. A claim goes to each partition
//! one of its endpoints routes to, and to each partition an earlier
//! revision left rows in; each of those records the claim's revisions, so
//! a partition decides on its own whether a row is live. Incidence is most
//! of the derivation work, so concurrent commits derive in parallel.
//!
//! A commit sends its batch after the WAL and the shard publish are
//! durable, then waits only for the workers that batch went to
//! (D-050-18). Each worker applies a batch to a private working copy, then
//! publishes an `Arc` through `ArcSwap`, tagged with the batch number. The
//! maps and the chart trie share structure, so that publish does not copy
//! the claims. Row lists inside those maps are reference-counted: a publish
//! bumps counters, and a write copies only the list it appends to.
//!
//! Batch numbers come from one counter, so they are a shared clock even
//! though every worker runs at its own pace. A read of node x picks the
//! newest batch number, waits until x's partition has applied what was
//! sent to it up to that number, and reads that partition's snapshot as of
//! that number. So a batch is seen whole or not at all, and a read waits
//! only for its own partition. A sealed read returns an error if the
//! deadline passes first.
//!
//! ```compile_fail
//! use infinite_db::derivation::DerivationBus;
//! ```

pub mod chart;
pub mod feed;
pub mod incidence;
pub mod judgment;
pub(crate) mod runs;
pub(crate) mod shared_vec;

use crate::sealed::{self, Root};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use infinite_db_vkey::order::Order;
use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::claim::Claim;
use crate::claim_order::ClaimOrder;
use crate::derivation::event::ClaimEvent;
use crate::derivation::{DerivationBackpressurePolicy, DerivationBus};
use crate::feed::{Batch, FeedError, FeedFilter, FeedStream, Source};
use crate::ids::NodeId;
use crate::index_recipe::Select;
use crate::kind::{Kind, Polarity};
use crate::kind::{SystemKind, SystemKindNames};
use crate::options::ReverseIndex;
use crate::presence::{Presence, latest_presence};
use crate::saved::Saved;
use crate::sealed_cut::SealedCut;
use crate::session::{SessionWatermarks, VersionVector};
use crate::shard_view::RevisionMeta;
use crate::task_pool::{Step, Task, TaskPool, Worker};
use crate::write::{Database, FeedResolver};
use crate::write::{ShardViews, ViewSource};

/// The bus subscribers. The id index lives with the blocks and is not one of these.
pub const CLOSED_SUBSCRIBERS: [&str; 4] = crate::derivation::CLOSED_SUBSCRIBERS;

#[derive(Clone)]
struct IndexState {
    incidence: incidence::IncidenceIndex,
    chart: chart::ChartIndex,
    /// The containers `chart` holds (D-050-57). A read of another
    /// container builds its chart from the claims instead.
    charts: Arc<Select<NodeId>>,
    judgment: judgment::JudgmentIndex,
    feed: feed::FeedIndex,
    /// Which spellings are system kinds in this database (D-050-61).
    names: SystemKindNames,
}

/// How a database reads its claims, the same for as long as it is open.
#[derive(Clone, Default)]
pub(crate) struct Reading {
    /// Which spellings are system kinds (D-050-61).
    pub names: SystemKindNames,
    /// Which revision of an id is its latest (D-050-93).
    pub order: ClaimOrder,
}

impl Default for IndexState {
    fn default() -> Self {
        Self {
            incidence: incidence::IncidenceIndex::default(),
            chart: chart::ChartIndex::default(),
            charts: Arc::new(Select::All),
            judgment: judgment::JudgmentIndex::default(),
            feed: feed::FeedIndex::default(),
            names: SystemKindNames::default(),
        }
    }
}

/// Keep `claim` in the chart under `charts`: a place claim of a declared
/// container, or any claim the chart ignores anyway.
fn charted(claim: &Claim, charts: &Select<NodeId>, names: SystemKindNames) -> bool {
    chart::container_of_named(claim, names).is_none_or(|container| charts.contains(&container))
}

/// What the derivation workers build under (D-050-56, D-050-57).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DerivePlan {
    pub reverse: ReverseIndex,
    pub charts: Select<NodeId>,
}

/// The claims a rebuild starts from.
pub(crate) enum RebuildSource {
    /// Lists that share no id, each sorted by id, then revision. They are
    /// worked on side by side (D-050-87).
    Runs(Vec<Vec<Claim>>),
    /// What [`gather`] made of shard views.
    Gathered(Gathered),
    /// Shard views taken while commits were held off; the worker reads
    /// their claims itself, so the caller does not wait for the decode.
    Views(ShardViews),
}

/// The claims an index holds in memory, and where the rest are.
pub(crate) struct Gathered {
    /// As in [`RebuildSource::Runs`]. With `saved`, only the ids that were
    /// written since their shard was opened, each with every claim it has.
    pub runs: Vec<Vec<Claim>>,
    /// The places and judgments that are only in `saved`.
    pub placed: Vec<Claim>,
    /// The rows of the blocks that have catalogues (D-050-88).
    pub saved: Option<Arc<Saved>>,
}

/// Read what a rebuild over `views` needs.
pub(crate) fn gather(views: &ShardViews, names: SystemKindNames, threads: usize) -> Gathered {
    let saved = views.saved();
    let placed = match &saved {
        None => Vec::new(),
        Some(_) => crate::parallel::map(threads, views.all().iter().collect(), |view| {
            view.system_claims(|kind| {
                names.is(kind.as_str(), SystemKind::Place)
                    || names.is(kind.as_str(), SystemKind::Judgment)
            })
        })
        .concat(),
    };
    Gathered {
        runs: crate::parallel::map(threads, views.all().iter().collect(), |view| {
            view.claims_over_base()
        }),
        placed,
        saved,
    }
}

impl RebuildSource {
    fn len(&self) -> usize {
        match self {
            RebuildSource::Runs(runs) => runs.iter().map(Vec::len).sum(),
            RebuildSource::Gathered(gathered) => gathered.runs.iter().map(Vec::len).sum(),
            RebuildSource::Views(views) => views.all().iter().map(|view| view.len()).sum(),
        }
    }

    fn gathered(self, names: SystemKindNames, threads: usize) -> Gathered {
        match self {
            RebuildSource::Runs(runs) => Gathered {
                runs,
                placed: Vec::new(),
                saved: None,
            },
            RebuildSource::Gathered(gathered) => gathered,
            RebuildSource::Views(views) => gather(&views, names, threads),
        }
    }
}

impl IndexState {
    /// An empty state for a database read as `reading` says.
    fn empty(reading: &Reading) -> Self {
        let (names, order) = (reading.names, &reading.order);
        let mut incidence = incidence::IncidenceIndex::default();
        incidence.set_order(order.clone());
        Self {
            incidence,
            chart: chart::ChartIndex::from_claims_in(&[], names, order.clone()),
            judgment: judgment::JudgmentIndex::from_claims_in(&[], names, order.clone()),
            names,
            ..Self::default()
        }
    }

    /// The global state of `runs`' claims, from what each run gave.
    fn global_from(
        mut placed: Vec<Claim>,
        feed: Vec<Vec<feed::FeedEntry>>,
        saved: Option<Arc<Saved>>,
        charts: Arc<Select<NodeId>>,
        reading: &Reading,
    ) -> Self {
        let (names, order) = (reading.names, &reading.order);
        // Which lane count a chart takes depends on the order, so it is one
        // order whatever the shards are.
        placed.sort_by_key(Claim::residence_key);
        placed.dedup_by_key(|claim| claim.residence_key());
        let mut feed = feed::FeedIndex::from_runs(feed);
        feed.set_saved(saved);
        Self {
            incidence: incidence::IncidenceIndex::default(),
            chart: chart::ChartIndex::from_claims_in(&placed, names, order.clone()),
            charts,
            judgment: judgment::JudgmentIndex::from_claims_in(&placed, names, order.clone()),
            feed,
            names,
        }
    }

    fn partition_from(
        runs: Vec<Vec<Claim>>,
        saved: Option<Arc<Saved>>,
        policy: &Arc<ReverseIndex>,
        keep: impl Fn(NodeId) -> bool,
        spill: Option<Arc<runs::Spill>>,
        order: ClaimOrder,
    ) -> Self {
        let mut incidence = incidence::IncidenceIndex::from_runs(runs, policy, keep, spill, order);
        if let Some(saved) = saved {
            incidence.set_saved(saved, Arc::clone(policy));
        }
        Self {
            incidence,
            ..Self::default()
        }
    }

    /// All but the feed, which the worker admits first.
    fn admit_global(&mut self, claims: &[Claim]) {
        for claim in claims {
            if charted(claim, &self.charts, self.names) {
                self.chart.admit_one(claim);
            }
        }
        self.judgment.admit(claims);
    }

    fn set_floor(&mut self, floor: &VersionVector) {
        self.feed.set_floor(floor);
        self.chart.set_floor(floor);
    }
}

/// Every command a worker applies carries a batch number. The global
/// worker numbers batches in the order it takes them from its queue, so
/// the numbers are a shared clock even though each worker runs at its own
/// pace. Writers send 0; the global worker fills it in.
enum Cmd {
    Admit(Vec<Claim>),
    /// A partition's share of an admitted batch.
    AdmitPart(u64, Share),
    Floor(u64, VersionVector, mpsc::Sender<()>),
    /// Replace every row with these claims' rows, under a new reverse
    /// policy if one is given (D-050-56).
    Rebuild(RebuildSource, Option<Arc<DerivePlan>>, mpsc::Sender<()>),
    /// A partition's share of a rebuild, already resolved to claims.
    RebuildPart(u64, RebuildShare, Option<Arc<DerivePlan>>, Arc<Rebuilt>),
    Shutdown,
}

/// What one partition gets of a rebuild: claims, and where the rest are.
type RebuildShare = (Vec<Vec<Claim>>, Option<Arc<Saved>>);

/// What one partition gets of an admitted batch.
#[derive(Clone, Default)]
struct Share {
    /// Claims with no other revision.
    sole: Vec<Claim>,
    claims: Vec<Claim>,
    /// Revisions the partition was not told of when they came: of a claim
    /// that was sole until now, or newer than a claim whose rows are the
    /// first here (D-050-73).
    known: Vec<incidence::Revision>,
}

/// Held by every worker with a share of a rebuild. The caller hears when
/// the last of them lets go.
struct Rebuilt(mpsc::Sender<()>);

impl Drop for Rebuilt {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

/// Published snapshots a reader can still pick from, oldest first, each
/// tagged with the batch it reflects.
type History = Vec<(u64, Arc<IndexState>)>;

/// How many published snapshots a worker keeps for readers that want an
/// earlier batch than its newest.
const KEEP: usize = 8;

/// Incidence partitions in unit tests.
#[cfg(test)]
const DEFAULT_PARTITIONS: usize = 8;

/// The most incidence partitions. The global worker remembers, per claim,
/// which partitions hold its rows as one `u64` bit set.
pub const MAX_INDEX_PARTITIONS: usize = 64;

/// The partition that holds the rows naming `node`. All 128 bits of the id
/// are mixed in: the shard function only sees the low 64, which is fine
/// for storage but would put ids that differ only in their high half on
/// one partition. Not stored, so this can change between versions.
fn route(node: NodeId, parts: usize) -> usize {
    let raw = node.raw();
    let folded = (raw as u64) ^ ((raw >> 64) as u64).rotate_left(32);
    let mixed = (folded ^ (folded >> 33)).wrapping_mul(0xFF51_AFD7_ED55_8CCD);
    ((mixed ^ (mixed >> 33)) % parts as u64) as usize
}

/// Queue depth for each worker. A writer that outruns derivation blocks
/// on the global queue instead of queueing every claim.
const QUEUE: usize = 64;

/// The parts of a worker its feeder and its readers share.
struct WorkerHandle {
    tx: SyncSender<Cmd>,
    task: Arc<Task>,
    /// Commands in the channel, at most [`QUEUE`].
    queued: AtomicUsize,
    published: Arc<ArcSwap<History>>,
    /// Batch number of the last command sent to this worker.
    sent: AtomicU64,
    progress: IndexProgress,
}

impl WorkerHandle {
    fn new(tx: SyncSender<Cmd>, task: Arc<Task>) -> Self {
        Self {
            tx,
            task,
            queued: AtomicUsize::new(0),
            published: Arc::new(ArcSwap::from_pointee(vec![(
                0u64,
                Arc::new(IndexState::default()),
            )])),
            sent: AtomicU64::new(0),
            progress: IndexProgress::new(),
        }
    }

    fn send(&self, seq: u64, cmd: Cmd) {
        self.sent.fetch_max(seq, Ordering::Release);
        self.push(cmd);
    }

    /// Queue a command, blocking while the channel is full. A stopped
    /// worker drops it; readers then time out.
    fn push(&self, cmd: Cmd) {
        self.queued.fetch_add(1, Ordering::AcqRel);
        if self.tx.send(cmd).is_ok() {
            self.task.notify();
        } else {
            self.queued.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Whether the one worker that feeds this one can send without blocking.
    fn has_room(&self) -> bool {
        self.queued.load(Ordering::Acquire) < QUEUE
    }

    /// The newest snapshot at or before batch `at`, if still kept.
    fn snapshot_at(&self, at: u64) -> Option<Arc<IndexState>> {
        self.published
            .load()
            .iter()
            .rev()
            .find(|(seq, _)| *seq <= at)
            .map(|(_, state)| Arc::clone(state))
    }

    fn newest(&self) -> Arc<IndexState> {
        let history = self.published.load();
        Arc::clone(&history.last().expect("history is never empty").1)
    }

    /// Publish a snapshot that shares unchanged structure with `working`,
    /// keeping the last [`KEEP`]. A rebuild drops the older ones: a reader
    /// that wanted an earlier batch takes a newer cut.
    fn publish(&self, seq: u64, working: &IndexState, reset: bool) {
        let current = self.published.load();
        let mut next: History = if reset {
            Vec::with_capacity(1)
        } else {
            let skip = (current.len() + 1).saturating_sub(KEEP);
            current.iter().skip(skip).cloned().collect()
        };
        next.push((seq, Arc::new(working.clone())));
        self.published.store(Arc::new(next));
        self.progress.note_applied(seq);
    }
}

struct Inner {
    global: WorkerHandle,
    partitions: Vec<WorkerHandle>,
    /// Commands writers have handed to the global queue.
    submitted: AtomicU64,
    /// Batch number of the last command the global worker has passed on to
    /// the partitions it touches.
    dispatched: IndexProgress,
    /// The reverse policy readers check; workers keep their own copy,
    /// replaced only by a rebuild, so a batch never sees two policies.
    policy: ArcSwap<ReverseIndex>,
    /// Where partitions spill incidence rows to sorted runs, if they do
    /// (D-050-58).
    spill: Option<Arc<runs::Spill>>,
    reading: Reading,
}

/// One batch number and, for each partition, the last batch sent to it.
struct Cut {
    at: u64,
    sent: Vec<u64>,
}

impl Inner {
    fn submit(&self, cmd: Cmd) {
        self.submitted.fetch_add(1, Ordering::AcqRel);
        self.global.push(cmd);
    }

    /// Every command submitted before this call has been numbered and
    /// passed on. `at` covers them all; `sent` says how far each partition
    /// must get before it reflects `at`.
    fn cut(&self, deadline_at: Instant) -> Result<Cut, crate::engine_error::EngineError> {
        let target = self.submitted.load(Ordering::Acquire);
        wait_applied(&self.dispatched, target, deadline_at)?;
        let at = self.dispatched.applied.load(Ordering::Acquire);
        let sent = self
            .partitions
            .iter()
            .map(|part| part.sent.load(Ordering::Acquire))
            .collect();
        Ok(Cut { at, sent })
    }

    fn wait_partitions(
        &self,
        cut: &Cut,
        deadline_at: Instant,
    ) -> Result<(), crate::engine_error::EngineError> {
        for (part, target) in self.partitions.iter().zip(&cut.sent) {
            wait_applied(&part.progress, *target, deadline_at)?;
        }
        Ok(())
    }

    fn wait_all(&self, deadline: Duration) -> Result<(), crate::engine_error::EngineError> {
        let deadline_at = Instant::now() + deadline;
        let cut = self.cut(deadline_at)?;
        wait_applied(&self.global.progress, cut.at, deadline_at)?;
        self.wait_partitions(&cut, deadline_at)
    }

    /// The partition holding `node`'s rows, as of a batch that covers
    /// every command submitted before this call. Only that partition is
    /// waited for: a read of x never waits on derivation for other nodes.
    fn snapshot_for(
        &self,
        node: NodeId,
        deadline: Duration,
    ) -> Result<Arc<IndexState>, crate::engine_error::EngineError> {
        let deadline_at = Instant::now() + deadline;
        let part = &self.partitions[route(node, self.partitions.len())];
        loop {
            let target = self.submitted.load(Ordering::Acquire);
            wait_applied(&self.dispatched, target, deadline_at)?;
            let at = self.dispatched.applied.load(Ordering::Acquire);
            let sent = part.sent.load(Ordering::Acquire);
            wait_applied(&part.progress, sent, deadline_at)?;
            if let Some(state) = part.snapshot_at(at) {
                return Ok(state);
            }
            // The partition published more than KEEP batches past this cut
            // while the reader waited. Take a newer cut.
            if Instant::now() >= deadline_at {
                return Err(crate::engine_error::EngineError::IndexLag);
            }
        }
    }
}

/// See [`Indexes::handle`].
#[derive(Clone)]
pub(crate) struct IndexHandle(Arc<Inner>);

impl IndexHandle {
    pub(crate) fn start_rebuild(
        &self,
        source: RebuildSource,
        plan: Option<DerivePlan>,
    ) -> mpsc::Receiver<()> {
        let plan = plan.map(|plan| {
            self.0.policy.store(Arc::new(plan.reverse.clone()));
            Arc::new(plan)
        });
        let (done_tx, done_rx) = mpsc::channel();
        self.0.submit(Cmd::Rebuild(source, plan, done_tx));
        done_rx
    }
}

/// Memory one incidence row costs while it is held in memory: the row, and
/// for a node with few of them its list and its map entry (D-050-83).
const ROW_MEMORY: u64 = 160;

/// Memory one tag or scope set entry costs in a shard view's maps: the id
/// in a set, or a tag key of its own, and its share of the map nodes.
const ENTRY_MEMORY: u64 = 80;

/// Where incidence rows and tag and scope entries spill, if they do.
pub(crate) type Spills = (Option<Arc<runs::Spill>>, Option<Arc<runs::KeySpill>>);

/// The spill targets for a database at `root`, given the bytes its index
/// rows may hold: half for incidence rows across `partitions` (D-050-58),
/// half for the tag index and scope sets across `shards` (D-050-60).
/// `None` keeps everything in memory.
pub(crate) fn spill_for(
    root: &(impl Root + ?Sized),
    bytes: Option<u64>,
    partitions: usize,
    shards: usize,
) -> io::Result<Spills> {
    let partitions = partitions.clamp(1, MAX_INDEX_PARTITIONS) as u64;
    let Some(bytes) = bytes else {
        // Clear runs a spilling open left behind.
        let left = root.path().join(runs::RUNS_DIR);
        if left.exists() {
            let _ = std::fs::remove_dir_all(left);
        }
        return Ok((None, None));
    };
    let rows = (bytes / 2 / ROW_MEMORY / partitions) as usize;
    let spill = Arc::new(runs::Spill::create(root, rows)?);
    let entries = (bytes / 2 / ENTRY_MEMORY / shards.max(1) as u64) as usize;
    let keys = Arc::new(runs::KeySpill {
        spill: Arc::clone(&spill),
        entries: entries.max(runs::FENCE),
    });
    Ok((Some(spill), Some(keys)))
}

/// Index rows held in sorted run files on disk (D-050-58, D-050-60).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexRuns {
    /// Run files, across every partition.
    pub runs: usize,
    /// Rows in them.
    pub rows: u64,
    /// Spills that failed to write; their rows stayed in memory.
    pub failed_spills: u64,
    /// Tag index and scope set run files, across every shard (D-050-60).
    pub key_runs: usize,
    /// Entries in them.
    pub key_entries: u64,
}

/// The derived indexes (D-050-46).
pub struct Indexes {
    inner: Arc<Inner>,
    /// Each disconnects when its worker has stopped: the global one, then
    /// the partitions.
    stopped: Mutex<Vec<Receiver<()>>>,
}

/// Applied-batch mark. Waiters sleep on the condvar so a reader does not
/// sit on the Windows timer quantum after a worker finishes.
struct IndexProgress {
    /// Batch number of the last command applied.
    applied: AtomicU64,
    lock: Mutex<()>,
    ready: Condvar,
}

impl IndexProgress {
    fn new() -> Self {
        Self {
            applied: AtomicU64::new(0),
            lock: Mutex::new(()),
            ready: Condvar::new(),
        }
    }

    fn note_applied(&self, seq: u64) {
        self.applied.fetch_max(seq, Ordering::Release);
        let _guard = self
            .lock
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        self.ready.notify_all();
    }
}

impl Indexes {
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self::new(
            &TaskPool::start("index-derive", DEFAULT_PARTITIONS + 1).unwrap(),
            DEFAULT_PARTITIONS,
            ReverseIndex::All,
            None,
            Reading::default(),
            None,
        )
    }

    /// A global worker and `partitions` incidence partitions, clamped to
    /// `1..=MAX_INDEX_PARTITIONS`.
    /// `spill`, when given, caps the incidence rows each partition keeps in
    /// memory (D-050-58). The workers run on `pool`'s threads, which other
    /// databases may share (D-050-70).
    pub(crate) fn new(
        pool: &Arc<TaskPool>,
        partitions: usize,
        policy: ReverseIndex,
        spill: Option<Arc<runs::Spill>>,
        reading: Reading,
        views: Option<ViewSource>,
    ) -> Self {
        let partitions = partitions.clamp(1, MAX_INDEX_PARTITIONS);
        let mut stopped = Vec::with_capacity(partitions + 1);
        let mut worker = || {
            let (tx, rx) = mpsc::sync_channel(QUEUE);
            let (task, done) = Task::new(pool);
            stopped.push(done);
            (WorkerHandle::new(tx, task), Inbox::new(rx))
        };
        let (global, global_inbox) = worker();
        let (parts, inboxes): (Vec<_>, Vec<_>) = (0..partitions).map(|_| worker()).unzip();
        let inner = Arc::new(Inner {
            global,
            partitions: parts,
            submitted: AtomicU64::new(0),
            dispatched: IndexProgress::new(),
            policy: ArcSwap::from_pointee(policy),
            spill,
            reading: reading.clone(),
        });
        for (index, inbox) in inboxes.into_iter().enumerate() {
            let mut working = IndexState::empty(&reading);
            working.incidence.set_spill(inner.spill.clone());
            inner.partitions[index].task.install(PartitionWorker {
                inner: Arc::clone(&inner),
                index,
                inbox,
                policy: inner.policy.load_full(),
                working,
            });
        }
        inner.global.task.install(GlobalWorker {
            inner: Arc::clone(&inner),
            inbox: global_inbox,
            policy: inner.policy.load_full(),
            charts: Arc::new(Select::All),
            bus: DerivationBus::new(DerivationBackpressurePolicy::default()),
            working: IndexState::empty(&reading),
            seq: 0,
            held: HashMap::new(),
            saved: None,
            views,
        });
        Self {
            inner,
            stopped: Mutex::new(stopped),
        }
    }

    #[cfg(test)]
    fn partition_of(&self, node: NodeId) -> usize {
        route(node, self.inner.partitions.len())
    }

    /// How many incidence partitions this database derives into.
    pub(crate) fn partition_count(&self) -> usize {
        self.inner.partitions.len()
    }

    /// Run files the partitions' newest snapshots read (D-050-58).
    pub(crate) fn run_stats(&self) -> IndexRuns {
        let mut out = IndexRuns::default();
        for part in &self.inner.partitions {
            let (runs, rows, failures) = part.newest().incidence.run_stats();
            out.runs += runs;
            out.rows += rows;
            out.failed_spills += failures;
        }
        out
    }

    pub(crate) fn policy(&self) -> Arc<ReverseIndex> {
        self.inner.policy.load_full()
    }

    pub(crate) fn rebuild(&self, claims: &[Claim]) {
        let mut claims = claims.to_vec();
        claims.sort_by_key(Claim::residence_key);
        self.rebuild_from(RebuildSource::Runs(vec![claims]));
    }

    fn rebuild_from(&self, source: RebuildSource) {
        self.start_rebuild(source, None)
            .recv()
            .expect("derivation thread stopped before the rebuild was applied");
    }

    /// Queue a rebuild from `source`, switching to `plan` first if given,
    /// and return at once. The receiver yields when every partition has
    /// applied it. Commands queued after this one apply on top of it.
    pub(crate) fn start_rebuild(
        &self,
        source: RebuildSource,
        plan: Option<DerivePlan>,
    ) -> mpsc::Receiver<()> {
        self.handle().start_rebuild(source, plan)
    }

    /// A handle that can queue rebuilds from another thread. It does not
    /// keep the workers running: once the `Indexes` drop, a rebuild it
    /// queues never completes and its receiver reports that.
    pub(crate) fn handle(&self) -> IndexHandle {
        IndexHandle(Arc::clone(&self.inner))
    }

    /// Hand a committed batch to derivation and return. Nothing waits for
    /// it here: a read that needs it waits for its own cut (D-050-46).
    pub(crate) fn admit(&self, claims: &[Claim]) {
        if claims.is_empty() {
            return;
        }
        self.inner.submit(Cmd::Admit(claims.to_vec()));
    }

    pub(crate) fn set_floor(&self, floor: &VersionVector) {
        let (done_tx, done_rx) = mpsc::channel();
        self.inner.submit(Cmd::Floor(0, floor.clone(), done_tx));
        done_rx
            .recv()
            .expect("derivation thread stopped before the floor was applied");
    }

    /// Block until every batch submitted so far has been applied everywhere.
    pub(crate) fn wait_caught_up(&self) -> Result<(), crate::engine_error::EngineError> {
        self.wait_caught_up_for(Duration::from_secs(30))
    }

    pub(crate) fn wait_caught_up_for(
        &self,
        deadline: Duration,
    ) -> Result<(), crate::engine_error::EngineError> {
        self.inner.wait_all(deadline)
    }

    pub(crate) fn persist_floor(&self, root: &(impl Root + ?Sized)) -> io::Result<()> {
        write_floor(root, &self.inner.global.newest().feed.floor_vector())
    }

    /// The newest global state: feed, chart, judgments.
    fn load(&self) -> Arc<IndexState> {
        self.inner.global.newest()
    }

    fn load_for_live_read(&self) -> Arc<IndexState> {
        let _ = self.wait_global();
        self.load()
    }

    /// Wait until the global worker has applied every submitted batch.
    fn wait_global(&self) -> Result<(), crate::engine_error::EngineError> {
        let deadline_at = Instant::now() + Duration::from_secs(30);
        let cut = self.inner.cut(deadline_at)?;
        wait_applied(&self.inner.global.progress, cut.at, deadline_at)
    }

    /// The partition holding `node`'s rows, covering every submitted batch.
    fn snapshot_for(
        &self,
        node: NodeId,
    ) -> Result<Arc<IndexState>, crate::engine_error::EngineError> {
        self.inner.snapshot_for(node, Duration::from_secs(30))
    }
}

impl Drop for Indexes {
    fn drop(&mut self) {
        let stopped = self
            .stopped
            .get_mut()
            .unwrap_or_else(|poison| poison.into_inner());
        // The global worker first: once it has stopped, nothing else feeds
        // the partitions.
        self.inner.global.push(Cmd::Shutdown);
        let _ = stopped[0].recv();
        for part in &self.inner.partitions {
            part.push(Cmd::Shutdown);
        }
        for done in &stopped[1..] {
            let _ = done.recv();
        }
    }
}

/// Commands for one worker: its channel, and those it took off the channel
/// while a rebuild ran, in the order they came.
struct Inbox {
    rx: Receiver<Cmd>,
    pending: VecDeque<Cmd>,
}

/// A rebuild of fewer claims than this is done where it stands; a helper
/// thread would cost more than the writers would wait.
const INLINE_REBUILD: usize = 2_048;

impl Inbox {
    fn new(rx: Receiver<Cmd>) -> Self {
        Self {
            rx,
            pending: VecDeque::new(),
        }
    }

    /// The next command. `None` once every sender is gone.
    fn next(&mut self, handle: &WorkerHandle) -> Option<Cmd> {
        if let Some(cmd) = self.pending.pop_front() {
            return Some(cmd);
        }
        let cmd = self.rx.recv().ok()?;
        handle.queued.fetch_sub(1, Ordering::AcqRel);
        Some(cmd)
    }

    /// Run `work` on a helper thread while this worker keeps taking
    /// commands off its queue, so writers never block on a full queue
    /// during a background rebuild (D-050-57). The commands apply after the
    /// work.
    fn while_queueing<T: Send + 'static>(
        &mut self,
        handle: &WorkerHandle,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> T {
        let (done_tx, done_rx) = mpsc::channel();
        let helper = thread::Builder::new()
            .name("index-rebuild".into())
            .spawn(move || {
                let _ = done_tx.send(work());
            })
            .expect("spawn the rebuild helper");
        let out = loop {
            if let Ok(out) = done_rx.try_recv() {
                break out;
            }
            match self.rx.recv_timeout(Duration::from_millis(1)) {
                Ok(cmd) => {
                    handle.queued.fetch_sub(1, Ordering::AcqRel);
                    self.pending.push_back(cmd);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    break done_rx.recv().expect("the rebuild helper finishes");
                }
            }
        };
        let _ = helper.join();
        out
    }
}

/// Where a claim has incidence rows.
#[derive(Clone, Copy, Default)]
struct Held {
    /// Partitions holding rows of any revision of it. A new revision goes
    /// there too, so rows it replaces stop being live.
    parts: u64,
    /// Those partitions know it has one revision, the one of the rows.
    sole: bool,
}

/// The global worker. It numbers each command, passes each partition its
/// share first so the partitions start at once, then keeps the feed, the
/// chart and the judgments itself.
struct GlobalWorker {
    inner: Arc<Inner>,
    inbox: Inbox,
    policy: Arc<ReverseIndex>,
    charts: Arc<Select<NodeId>>,
    bus: DerivationBus,
    working: IndexState,
    seq: u64,
    /// Of the claims whose rows are in memory.
    held: HashMap<NodeId, Held>,
    /// The rows that are not (D-050-88).
    saved: Option<Arc<Saved>>,
    /// Where the revisions of an id can be looked up. `None` in tests that
    /// run the workers without a database.
    views: Option<ViewSource>,
}

impl Worker for GlobalWorker {
    fn step(&mut self) -> Step {
        // A command sends each partition at most one. Blocking on a full
        // partition would hold a thread that partition may need, so this
        // worker lets others run instead (D-050-70).
        if !self.inner.partitions.iter().all(WorkerHandle::has_room) {
            return Step::Later;
        }
        let Some(cmd) = self.inbox.next(&self.inner.global) else {
            return Step::Stop;
        };
        if matches!(cmd, Cmd::Shutdown) {
            return Step::Stop;
        }
        self.seq += 1;
        match cmd {
            Cmd::Shutdown => unreachable!("handled above"),
            Cmd::Admit(claims) => self.admit(&claims),
            Cmd::Floor(_, floor, done) => {
                self.inner.dispatched.note_applied(self.seq);
                self.working.set_floor(&floor);
                self.inner.global.publish(self.seq, &self.working, false);
                let _ = done.send(());
            }
            Cmd::RebuildPart(..) | Cmd::AdmitPart(..) => unreachable!("partitions only"),
            Cmd::Rebuild(source, plan, done) => self.rebuild(source, plan, done),
        }
        Step::Done
    }
}

impl GlobalWorker {
    fn admit(&mut self, claims: &[Claim]) {
        let parts = self.inner.partitions.len();
        let mut shares = vec![Share::default(); parts];
        let views = self.views.as_ref().and_then(ViewSource::load);
        let order = &self.inner.reading.order;
        // First, so that the feed knows this batch below.
        for claim in claims {
            self.working.feed.admit_one(claim);
        }
        for claim in claims {
            let mut mask = rows_mask(claim, &self.policy, parts);
            let was = self.held.get(&claim.id()).copied().unwrap_or_default();
            // The first write to a claim that is only in catalogues brings
            // all of it to memory, and the partitions stop looking there.
            let earlier = match &self.saved {
                Some(saved) if was.parts == 0 => saved.of(claim.id()),
                _ => None,
            };
            let earlier = earlier.map_or(Vec::new(), |base| base.claims_of(claim.id()));
            for claim in &earlier {
                mask |= rows_mask(claim, &self.policy, parts);
            }
            let send = was.parts | mask;
            if send == 0 {
                continue;
            }
            // A commit can land after one with a newer stamp, and the shard
            // views can be ahead of this batch: ask the feed which of the
            // other revisions are in. The rest come in their own batch.
            let rows = views
                .as_ref()
                .and_then(|views| views.of(claim.id()).history(claim.id()));
            let rows = rows.as_deref();
            let known = |meta: &&RevisionMeta| {
                meta.revision() != claim.revision()
                    && self.working.feed.knows(meta.session(), meta.revision())
            };
            let revision = |meta: &RevisionMeta| incidence::Revision {
                id: claim.id(),
                revision: meta.revision(),
                session: meta.session(),
                tombstone: meta.tombstone(),
            };
            let newer = || {
                rows.into_iter()
                    .flat_map(|rows| rows.iter().rev())
                    .take_while(|meta| order.is_newer(meta.revision(), claim.revision()))
                    .filter(known)
            };
            let new_to = mask & !was.parts;
            let sole =
                was.parts == 0 && earlier.is_empty() && views.is_some() && newer().next().is_none();
            self.held.insert(claim.id(), Held { parts: send, sole });
            if sole {
                for_each_bit(send, |part| shares[part].sole.push(claim.clone()));
                continue;
            }
            for claim in earlier.iter().chain([claim]) {
                for_each_bit(send, |part| shares[part].claims.push(claim.clone()));
            }
            if was.sole {
                for meta in rows.into_iter().flatten().filter(known) {
                    for_each_bit(send, |part| shares[part].known.push(revision(meta)));
                }
            } else if new_to != 0 {
                for meta in newer() {
                    for_each_bit(new_to, |part| shares[part].known.push(revision(meta)));
                }
            }
        }
        for (part, share) in self.inner.partitions.iter().zip(shares) {
            if !(share.sole.is_empty() && share.claims.is_empty()) {
                part.send(self.seq, Cmd::AdmitPart(self.seq, share));
            }
        }
        self.inner.dispatched.note_applied(self.seq);
        apply_bus(&mut self.bus, claims);
        self.working.admit_global(claims);
        self.inner.global.publish(self.seq, &self.working, false);
    }

    /// Decoding, grouping and building run on helpers while this worker
    /// keeps taking commands, so a writer never blocks on a full queue
    /// during a background rebuild (D-050-57).
    fn rebuild(
        &mut self,
        source: RebuildSource,
        next_plan: Option<Arc<DerivePlan>>,
        done: mpsc::Sender<()>,
    ) {
        let inner = Arc::clone(&self.inner);
        let parts = inner.partitions.len();
        if let Some(next) = &next_plan {
            self.policy = Arc::new(next.reverse.clone());
            self.charts = Arc::new(next.charts.clone());
        }
        let policy = Arc::clone(&self.policy);
        let charts = Arc::clone(&self.charts);
        let reading = inner.reading.clone();
        let names = reading.names;
        let small = source.len() < INLINE_REBUILD;
        let threads = match small {
            true => 1,
            false => parts.min(crate::parallel::cpus()),
        };
        let group = move || {
            let Gathered {
                runs,
                mut placed,
                saved,
            } = source.gathered(names, threads);
            placed.retain(|claim| charted(claim, &charts, names));
            let runs = crate::parallel::map(threads, runs, |claims| {
                RunGroups::of(&claims, parts, &policy, &charts, names)
            });
            (runs, placed, saved)
        };
        let (runs, mut placed, saved) = if small {
            group()
        } else {
            self.inbox.while_queueing(&inner.global, group)
        };
        let mut groups: Vec<Vec<Vec<Claim>>> = (0..parts).map(|_| Vec::new()).collect();
        let mut held = Vec::new();
        let mut feed = Vec::new();
        for run in runs {
            for (group, share) in groups.iter_mut().zip(run.groups) {
                group.push(share);
            }
            held.push(run.held);
            placed.extend(run.placed);
            feed.push(run.feed);
        }
        let done = Arc::new(Rebuilt(done));
        for (part, group) in inner.partitions.iter().zip(groups) {
            let group = (group, saved.clone());
            let share = Cmd::RebuildPart(self.seq, group, next_plan.clone(), Arc::clone(&done));
            part.send(self.seq, share);
        }
        inner.dispatched.note_applied(self.seq);
        let floor = self.working.feed.floor_vector();
        self.saved = saved.clone();
        let charts = Arc::clone(&self.charts);
        let build = move || {
            let holds = move || {
                let mut all = HashMap::with_capacity(held.iter().map(Vec::len).sum());
                all.extend(held.into_iter().flatten());
                all
            };
            let state = move || IndexState::global_from(placed, feed, saved, charts, &reading);
            if small || threads < 2 {
                return (holds(), state());
            }
            thread::scope(|scope| {
                let holds = scope.spawn(holds);
                let state = state();
                (holds.join().expect("the held map is built"), state)
            })
        };
        (self.held, self.working) = if small {
            build()
        } else {
            self.inbox.while_queueing(&inner.global, build)
        };
        self.working.set_floor(&floor);
        inner.global.publish(self.seq, &self.working, true);
    }
}

/// What a rebuild takes from one run of claims.
struct RunGroups {
    /// Each partition's share.
    groups: Vec<Vec<Claim>>,
    held: Vec<(NodeId, Held)>,
    /// The claims the chart and the judgments read.
    placed: Vec<Claim>,
    /// In feed order.
    feed: Vec<feed::FeedEntry>,
}

impl RunGroups {
    /// `claims` are sorted by id, then revision.
    fn of(
        claims: &[Claim],
        parts: usize,
        policy: &ReverseIndex,
        charts: &Select<NodeId>,
        names: SystemKindNames,
    ) -> Self {
        let mut out = Self {
            groups: vec![Vec::new(); parts],
            held: Vec::new(),
            placed: Vec::new(),
            feed: Vec::with_capacity(claims.len()),
        };
        // Every revision of an id goes to every partition any of its
        // revisions has rows in.
        for revisions in claims.chunk_by(|a, b| a.id() == b.id()) {
            let masks = revisions
                .iter()
                .map(|claim| rows_mask(claim, policy, parts));
            let parts = masks.fold(0, |all, mask| all | mask);
            if parts != 0 {
                let sole = revisions.len() == 1;
                out.held.push((revisions[0].id(), Held { parts, sole }));
            }
            for claim in revisions {
                for_each_bit(parts, |part| out.groups[part].push(claim.clone()));
                out.feed.push(feed::FeedEntry::of(claim));
                let kind = claim.kind().as_str();
                if names.is(kind, SystemKind::Judgment)
                    || (names.is(kind, SystemKind::Place) && charted(claim, charts, names))
                {
                    out.placed.push(claim.clone());
                }
            }
        }
        out.feed
            .sort_unstable_by_key(|entry| (entry.session, entry.revision));
        out
    }
}

/// The partitions `claim`'s own rows route to: none for a tombstone or a
/// kind the policy leaves out.
fn rows_mask(claim: &Claim, policy: &ReverseIndex, parts: usize) -> u64 {
    if claim.tombstone() || !policy.indexes(claim.kind().as_str()) {
        return 0;
    }
    claim.endpoints().iter().fold(0, |mask, endpoint| {
        mask | 1u64 << route(endpoint.node(), parts)
    })
}

fn for_each_bit(mut mask: u64, mut f: impl FnMut(usize)) {
    while mask != 0 {
        f(mask.trailing_zeros() as usize);
        mask &= mask - 1;
    }
}

/// One incidence partition: the rows naming the nodes that route here,
/// and the revisions of the claims that left them.
struct PartitionWorker {
    inner: Arc<Inner>,
    index: usize,
    inbox: Inbox,
    policy: Arc<ReverseIndex>,
    working: IndexState,
}

impl Worker for PartitionWorker {
    fn step(&mut self) -> Step {
        let inner = Arc::clone(&self.inner);
        let handle = &inner.partitions[self.index];
        let (index, parts) = (self.index, inner.partitions.len());
        let keep = move |node: NodeId| route(node, parts) == index;
        match self.inbox.next(handle) {
            None | Some(Cmd::Shutdown) => return Step::Stop,
            Some(Cmd::AdmitPart(seq, share)) => {
                let incidence = &mut self.working.incidence;
                for revision in share.known {
                    incidence.note(revision);
                }
                for claim in &share.sole {
                    incidence.admit_sole(claim, &self.policy, keep);
                }
                for claim in &share.claims {
                    incidence.admit_one_with(claim, &self.policy, keep);
                }
                incidence.maybe_spill();
                handle.publish(seq, &self.working, false);
            }
            Some(Cmd::Floor(seq, _, done)) => {
                handle.publish(seq, &self.working, false);
                let _ = done.send(());
            }
            Some(Cmd::Rebuild(..) | Cmd::Admit(..)) => {
                unreachable!("the global worker resolves these")
            }
            Some(Cmd::RebuildPart(seq, (claims, saved), next_plan, done)) => {
                if let Some(next) = next_plan {
                    self.policy = Arc::new(next.reverse.clone());
                }
                let policy = Arc::clone(&self.policy);
                let spill = inner.spill.clone();
                let small = claims.iter().map(Vec::len).sum::<usize>() < INLINE_REBUILD;
                let order = inner.reading.order.clone();
                let work =
                    move || IndexState::partition_from(claims, saved, &policy, keep, spill, order);
                self.working = if small {
                    work()
                } else {
                    self.inbox.while_queueing(handle, work)
                };
                handle.publish(seq, &self.working, true);
                drop(done);
            }
        }
        Step::Done
    }
}

fn apply_bus(bus: &mut DerivationBus, claims: &[Claim]) {
    for claim in claims {
        let event = ClaimEvent::from_claim(claim);
        let _ = bus.check_backpressure(event.session, event.revision);
        bus.begin(&event);
        bus.retire(&event);
    }
}
impl Database {
    /// How many incidence partitions this database derives into (D-050-47).
    pub fn index_partitions(&self) -> usize {
        self.indexes.partition_count()
    }

    /// Incidence rows spilled to sorted run files, and spills that failed
    /// (D-050-58). All zero when every row is held in memory.
    pub fn index_runs(&self) -> IndexRuns {
        let mut out = self.indexes.run_stats();
        for view in self.shard_views() {
            let (runs, entries) = view.key_run_stats();
            out.key_runs += runs;
            out.key_entries += entries;
        }
        out
    }

    /// Whether claims of `kind` get reverse-indexed rows (D-050-46).
    pub fn reverse_indexed(&self, kind: &Kind) -> bool {
        self.indexes.policy().indexes(kind.as_str())
    }

    pub fn incident(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        kind: Option<&Kind>,
    ) -> Vec<(NodeId, Polarity)> {
        let Ok(part) = self.indexes.snapshot_for(node) else {
            return Vec::new();
        };
        part.incidence
            .incident(node, polarity, kind)
            .into_iter()
            .map(|row| (row.claim, row.polarity))
            .collect()
    }

    pub fn incident_sealed(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        kind: Option<&Kind>,
        cut: &SealedCut,
    ) -> Result<Vec<(NodeId, Polarity)>, crate::engine_error::EngineError> {
        let part = self.indexes.snapshot_for(node)?;
        Ok(part
            .incidence
            .incident_at(node, polarity, kind, |session, revision| {
                cut.admits_revision(session, revision)
            })
            .into_iter()
            .map(|row| (row.claim, row.polarity))
            .collect())
    }

    /// The chart holding `container` (every container for `None`): the
    /// derived one if `state` keeps it, else one built now from the place
    /// claims, the same rows a kept chart would hold (D-050-57).
    fn chart_in<'a>(
        &self,
        state: &'a IndexState,
        container: Option<NodeId>,
    ) -> std::borrow::Cow<'a, chart::ChartIndex> {
        let kept = match container {
            Some(container) => state.charts.contains(&container),
            None => matches!(*state.charts, Select::All),
        };
        if kept {
            return std::borrow::Cow::Borrowed(&state.chart);
        }
        let mut places: Vec<Claim> = Vec::new();
        for view in self.shard_views() {
            let found = view.system_claims(|kind| state.names.is(kind.as_str(), SystemKind::Place));
            places.extend(found.into_iter().filter(|claim| {
                container.is_none_or(|wanted| {
                    chart::container_of_named(claim, state.names) == Some(wanted)
                })
            }));
        }
        std::borrow::Cow::Owned(chart::ChartIndex::from_claims_in(
            &places,
            state.names,
            self.claim_order(),
        ))
    }

    /// Whether a chart hit still stands among the revisions `admits` lets
    /// through (D-050-73).
    ///
    /// A container's chart is only told of place claims in that container. A
    /// place that moved to another container, or whose id became another
    /// kind, is still in it, so the revision rows have the last word. A newer
    /// place in the same container keeps the hit: the chart learns of that
    /// one itself, and may be a batch behind `views`.
    fn chart_hit_stands(
        &self,
        views: &ShardViews,
        hit: &chart::ChartHit,
        admits: impl Fn(crate::hlc::SessionId, crate::ids::RevisionId) -> bool,
    ) -> bool {
        let view = views.of(hit.claim);
        let Some(latest) = crate::shard_view::latest_admitted_meta(view, hit.claim, admits) else {
            return true;
        };
        if !self.claim_order.is_newer(latest.revision(), hit.revision) {
            return true;
        }
        let names = self.system_kind_names();
        !latest.tombstone()
            && names.is(latest.kind.as_str(), SystemKind::Place)
            && crate::shard_view::claim_at(view, hit.claim, latest.revision())
                .and_then(|claim| chart::container_of_named(&claim, names))
                == Some(hit.container)
    }

    pub fn chart_cell(&self, container: NodeId, cell: &VectorKey) -> Vec<NodeId> {
        let views = self.routed_views();
        let state = self.indexes.load_for_live_read();
        self.chart_in(&state, Some(container))
            .cell_candidates(container, cell)
            .into_iter()
            .filter(|hit| self.chart_hit_stands(&views, hit, |_, _| true))
            .map(|hit| hit.claim)
            .collect()
    }

    pub fn chart_cell_sealed(
        &self,
        container: NodeId,
        cell: &VectorKey,
        cut: &SealedCut,
    ) -> Result<Vec<NodeId>, crate::engine_error::EngineError> {
        let views = self.routed_views();
        self.indexes.wait_caught_up()?;
        let state = self.indexes.load();
        match self.chart_in(&state, Some(container)).cell_candidates_at(
            container,
            cell,
            |session, revision| cut.admits_revision(session, revision),
        ) {
            Ok(hits) => Ok(hits
                .into_iter()
                .filter(|hit| {
                    self.chart_hit_stands(&views, hit, |session, revision| {
                        cut.admits_revision(session, revision)
                    })
                })
                .map(|hit| hit.claim)
                .collect()),
            Err(oldest) => Err(crate::engine_error::EngineError::BehindRetention {
                oldest_available: oldest,
            }),
        }
    }

    pub fn chart_box(&self, container: NodeId, region: &BoxQuery) -> Vec<NodeId> {
        let views = self.routed_views();
        let state = self.indexes.load_for_live_read();
        self.chart_in(&state, Some(container))
            .box_candidates(container, region)
            .into_iter()
            .filter(|hit| self.chart_hit_stands(&views, hit, |_, _| true))
            .map(|hit| hit.claim)
            .collect()
    }

    pub fn chart_box_sealed(
        &self,
        container: NodeId,
        region: &BoxQuery,
        cut: &SealedCut,
    ) -> Result<Vec<NodeId>, crate::engine_error::EngineError> {
        let views = self.routed_views();
        self.indexes.wait_caught_up()?;
        let state = self.indexes.load();
        match self.chart_in(&state, Some(container)).box_candidates_at(
            container,
            region,
            |session, revision| cut.admits_revision(session, revision),
        ) {
            Ok(hits) => Ok(hits
                .into_iter()
                .filter(|hit| {
                    self.chart_hit_stands(&views, hit, |session, revision| {
                        cut.admits_revision(session, revision)
                    })
                })
                .map(|hit| hit.claim)
                .collect()),
            Err(oldest) => Err(crate::engine_error::EngineError::BehindRetention {
                oldest_available: oldest,
            }),
        }
    }

    pub fn chart_block_order(&self, container: NodeId, order: Order) -> Vec<VectorKey> {
        let views = self.routed_views();
        let state = self.indexes.load_for_live_read();
        self.chart_in(&state, Some(container))
            .block_order(container, order, |hit| {
                self.chart_hit_stands(&views, hit, |_, _| true)
            })
    }

    pub fn judgments_for(&self, node: NodeId) -> Vec<NodeId> {
        self.indexes
            .load_for_live_read()
            .judgment
            .for_subject(node)
            .into_iter()
            .map(|hit| hit.claim)
            .collect()
    }

    pub fn judgments_at_key(&self, key: &VectorKey) -> Vec<NodeId> {
        let views = self.routed_views();
        let state = self.indexes.load_for_live_read();
        let keys = self
            .chart_in(&state, None)
            .keys_by_subject(|hit| self.chart_hit_stands(&views, hit, |_, _| true));
        state
            .judgment
            .at_key(key, |node| keys.get(&node).cloned())
            .into_iter()
            .map(|hit| hit.claim)
            .collect()
    }

    pub fn judgment_subjects(&self) -> Vec<NodeId> {
        self.indexes.load_for_live_read().judgment.subjects()
    }

    /// Presence of a place claim id at a sealed cut. Not monotone.
    ///
    /// ```compile_fail
    /// use infinite_db::{Database, NodeId};
    /// fn demo(db: &Database) {
    ///     let _ = db.presence(NodeId::from_raw(1));
    /// }
    /// ```
    pub fn presence(
        &self,
        id: NodeId,
        cut: &SealedCut,
    ) -> Result<Presence, crate::engine_error::EngineError> {
        self.indexes.wait_caught_up()?;
        let mut history = self.claims_for(id).into_iter().rev();
        Ok(latest_presence(history.find(|claim| cut.admits(claim))))
    }

    pub fn subscribe(&self, cursor: &VersionVector) -> Result<FeedStream, FeedError> {
        self.subscribe_where(cursor, FeedFilter::default())
    }

    /// [`Self::subscribe`], handing out only what `filter` passes. The rest
    /// is skipped without reading its claims, and the cursor moves past it,
    /// so cursors of filtered and whole streams are interchangeable.
    pub fn subscribe_where(
        &self,
        cursor: &VersionVector,
        filter: FeedFilter,
    ) -> Result<FeedStream, FeedError> {
        let source = self.ledger_feed(filter);
        let batch = source.after(cursor)?;
        Ok(FeedStream::following(
            cursor.clone(),
            batch,
            Box::new(source),
        ))
    }

    fn ledger_feed(&self, filter: FeedFilter) -> LedgerFeed {
        LedgerFeed {
            filter,
            watermarks: Arc::clone(&self.watermarks),
            indexes: Arc::clone(&self.indexes.inner),
            resolver: self.feed_resolver(),
        }
    }

    /// The claims of one commit, in the order they were written (D-050-101).
    /// `commit` is one that [`Self::commits_from`] named.
    pub fn commit_claims(&self, commit: &crate::CommitSpan) -> Result<Vec<Claim>, FeedError> {
        let feed = self.ledger_feed(FeedFilter::default());
        feed.catch_up()?;
        let keys = feed
            .indexes
            .global
            .newest()
            .feed
            .within(commit.session, commit.first, commit.last)
            .map_err(|oldest_available| FeedError::BehindRetention { oldest_available })?;
        Ok(feed.resolver.resolve(&keys))
    }

    pub fn bootstrap(&self, cut: &SealedCut) -> Result<(Vec<Claim>, FeedStream), FeedError> {
        self.indexes
            .wait_caught_up()
            .map_err(|_| FeedError::NotCaughtUp)?;
        let keys = self
            .indexes
            .load()
            .feed
            .admitted(|session, revision| cut.admits_revision(session, revision));
        let mut snapshot = self.feed_resolver().resolve(&keys);
        snapshot.sort_by_key(|claim| (claim.session().0, claim.revision(), claim.id()));
        let stream = self.subscribe(cut.vector())?;
        Ok((snapshot, stream))
    }

    /// Wait until every batch submitted so far has been applied to the
    /// published indexes. Live index reads, sealed reads, and `commit` wait.
    pub fn wait_indexes(&self) -> Result<(), crate::engine_error::EngineError> {
        self.indexes.wait_caught_up()
    }

    pub fn set_feed_floor(
        &self,
        floor: VersionVector,
    ) -> Result<(), crate::engine_error::EngineError> {
        self.indexes.set_floor(&floor);
        self.indexes.persist_floor(&self.root)?;
        Ok(())
    }

    pub fn rebuild_indexes(&self) -> Result<(), crate::engine_error::EngineError> {
        self.indexes
            .rebuild_from(RebuildSource::Views(self.routed_views()));
        self.indexes.persist_floor(&self.root)?;
        Ok(())
    }

    pub fn drop_indexes(&self) -> Result<(), crate::engine_error::EngineError> {
        let dir = self.root.path().join("indexes");
        if dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        self.indexes.rebuild(&[]);
        Ok(())
    }
}

fn wait_applied(
    progress: &IndexProgress,
    target: u64,
    deadline_at: Instant,
) -> Result<(), crate::engine_error::EngineError> {
    let mut guard = progress
        .lock
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    loop {
        if progress.applied.load(Ordering::Acquire) >= target {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline_at {
            return Err(crate::engine_error::EngineError::IndexLag);
        }
        let (next, _) = progress
            .ready
            .wait_timeout(guard, deadline_at.saturating_duration_since(now))
            .unwrap_or_else(|poison| poison.into_inner());
        guard = next;
    }
}

/// The feed of a live database.
struct LedgerFeed {
    filter: FeedFilter,
    watermarks: Arc<SessionWatermarks>,
    indexes: Arc<Inner>,
    resolver: FeedResolver,
}

impl LedgerFeed {
    /// Wait until the feed holds every batch submitted so far.
    fn catch_up(&self) -> Result<(), FeedError> {
        let deadline_at = Instant::now() + Duration::from_secs(30);
        self.indexes
            .cut(deadline_at)
            .and_then(|cut| wait_applied(&self.indexes.global.progress, cut.at, deadline_at))
            .map_err(|_| FeedError::NotCaughtUp)
    }

    fn after(&self, cursor: &VersionVector) -> Result<Batch, FeedError> {
        // The vector first: a commit is submitted to the indexes before it
        // is stable, so waiting afterwards covers all the vector admits.
        let stable = self.watermarks.capture_version_vector();
        self.catch_up()?;
        let keys = self
            .indexes
            .global
            .newest()
            .feed
            .after(cursor)
            .map_err(|oldest_available| FeedError::BehindRetention { oldest_available })?;
        let mut target = stable;
        for (session, revision) in cursor.iter() {
            target.raise(*session, *revision);
        }
        // The index can already hold commits newer than the vector.
        for key in &keys {
            target.raise(key.session, key.revision);
        }
        let keys = if self.filter.is_open() {
            keys
        } else {
            self.resolver.passing(keys, &self.filter)
        };
        Ok(Batch { keys, target })
    }
}

impl Source for LedgerFeed {
    fn pull(&mut self, cursor: &VersionVector) -> Option<Batch> {
        self.after(cursor).ok()
    }

    fn resolve(&self, keys: &[feed::FeedEntry]) -> Vec<Claim> {
        self.resolver.resolve(keys)
    }
}

pub(crate) fn read_floor(root: &(impl Root + ?Sized)) -> VersionVector {
    let path = root.path().join("indexes").join("layout.bin");
    let Ok(bytes) = sealed::read_whole(root, &path) else {
        return VersionVector::default();
    };
    decode_floor(&bytes)
}

fn write_floor(root: &(impl Root + ?Sized), floor: &VersionVector) -> io::Result<()> {
    sealed::write_whole(
        root,
        &root.path().join("indexes").join("layout.bin"),
        &encode_floor(floor),
    )
}

fn encode_floor(floor: &VersionVector) -> Vec<u8> {
    let mut out = vec![0u8];
    floor.encode_into(&mut out);
    out
}

fn decode_floor(bytes: &[u8]) -> VersionVector {
    if bytes.len() < 5 {
        return VersionVector::default();
    }
    let mut at = 1;
    VersionVector::decode_from(bytes, &mut at).unwrap_or_default()
}

/// Brute-force cell filter used by the chart test, independent of the trie.
pub fn brute_cell(claims: &[Claim], container: NodeId, cell: &VectorKey) -> Vec<NodeId> {
    use crate::index::chart::place_key;
    use crate::kind::{KIND_PLACE, Polarity};
    use infinite_db_vkey::scalar::prefix_overlap;
    let mut ids: Vec<NodeId> = claims
        .iter()
        .filter(|claim| claim.kind().as_str() == KIND_PLACE && !claim.tombstone())
        .filter(|claim| {
            claim.endpoints().iter().any(|endpoint| {
                endpoint.polarity() == Polarity::Tail && endpoint.node() == container
            })
        })
        .filter(|claim| place_key(claim.payload()).is_some_and(|key| prefix_overlap(cell, &key)))
        .map(Claim::id)
        .collect();
    ids.sort();
    ids.dedup();
    ids
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::RevisionId;
    use crate::ids::SpaceId;
    use crate::kind::Kind;
    use infinite_db_vkey::VectorKey;

    fn claim(id: u128, seq: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("member"),
        )
        .with_payload(vec![id as u8])
    }

    /// A batch is seen whole or not at all. Each batch adds two edges to
    /// one hub from claims whose own ids route to different partitions, so
    /// each claim goes to two partitions; the hub's partition must still
    /// show both rows or neither, so a reader always counts an even number.
    #[test]
    fn a_batch_split_across_partitions_is_seen_whole() {
        use crate::claim::Endpoint;
        use crate::kind::{Directionality, Polarity, Role};
        let indexes = Arc::new(Indexes::empty());
        let hub = NodeId::from_raw(u128::MAX);
        let edge = |id: u128, seq: u64| {
            Claim::new(
                NodeId::from_raw(id),
                RevisionId::legacy(seq),
                SpaceId(1),
                Kind::new("ref"),
            )
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("self"), NodeId::from_raw(id))
                    .with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("ref"), hub).with_polarity(Polarity::Head),
            ])
        };
        // Pairs of ids on different partitions.
        let mut pairs = Vec::new();
        let mut next = 1u128;
        while pairs.len() < 300 {
            let a = next;
            let mut b = a + 1;
            while indexes.partition_of(NodeId::from_raw(b))
                == indexes.partition_of(NodeId::from_raw(a))
            {
                b += 1;
            }
            pairs.push((a, b));
            next = b + 1;
        }
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = {
            let indexes = Arc::clone(&indexes);
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                let mut reads = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let rows = indexes.snapshot_for(hub).unwrap().incidence.incident(
                        hub,
                        Some(Polarity::Head),
                        None,
                    );
                    assert_eq!(rows.len() % 2, 0, "saw half a batch: {} rows", rows.len());
                    reads += 1;
                }
                reads
            })
        };
        let mut seq = 0;
        for (a, b) in &pairs {
            seq += 2;
            indexes.admit(&[edge(*a, seq - 1), edge(*b, seq)]);
        }
        indexes.wait_caught_up().unwrap();
        stop.store(true, Ordering::Relaxed);
        let reads = reader.join().unwrap();
        assert!(reads > 0);
        assert_eq!(
            indexes
                .snapshot_for(hub)
                .unwrap()
                .incidence
                .incident(hub, Some(Polarity::Head), None)
                .len(),
            600
        );
    }

    /// A revision that points an edge at a node on another partition
    /// retires the old row there, and a tombstone retires the new one.
    #[test]
    fn a_revision_moving_an_edge_across_partitions_retires_the_old_row() {
        use crate::claim::Endpoint;
        use crate::kind::{Directionality, Polarity, Role};
        let indexes = Indexes::empty();
        let a = NodeId::from_raw(1_000);
        let b = (1_001..)
            .map(NodeId::from_raw)
            .find(|b| indexes.partition_of(*b) != indexes.partition_of(a))
            .unwrap();
        let edge = |to: NodeId, seq: u64| {
            Claim::new(
                NodeId::from_raw(7),
                RevisionId::legacy(seq),
                SpaceId(1),
                Kind::new("ref"),
            )
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("self"), NodeId::from_raw(7)).with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("to"), to).with_polarity(Polarity::Head),
            ])
        };
        let heads = |node: NodeId| {
            indexes
                .snapshot_for(node)
                .unwrap()
                .incidence
                .incident(node, Some(Polarity::Head), None)
                .len()
        };
        indexes.admit(&[edge(a, 1)]);
        assert_eq!((heads(a), heads(b)), (1, 0));
        indexes.admit(&[edge(b, 2)]);
        assert_eq!((heads(a), heads(b)), (0, 1));
        indexes.admit(&[edge(a, 3)]);
        assert_eq!((heads(a), heads(b)), (1, 0));
        indexes.admit(&[edge(a, 4).with_tombstone(true)]);
        assert_eq!((heads(a), heads(b)), (0, 0));
    }

    /// Ids that differ only in their high 64 bits still spread out.
    #[test]
    fn routing_mixes_the_high_half_of_the_id() {
        let parts: std::collections::BTreeSet<usize> = (0..64u128)
            .map(|high| route(NodeId::from_raw(high << 64 | 5), 8))
            .collect();
        assert!(parts.len() >= 6, "only {} partitions used", parts.len());
    }

    #[test]
    fn a_held_snapshot_stays_fixed_while_publish_advances() {
        let indexes = Indexes::empty();
        indexes.admit(&[claim(1, 1)]);
        indexes.wait_caught_up().unwrap();
        let held = indexes.load();
        assert!(
            indexes
                .snapshot_for(NodeId::from_raw(1))
                .unwrap()
                .incidence
                .incident(NodeId::from_raw(1), None, None)
                .is_empty()
        );
        assert_eq!(held.feed.after(&VersionVector::default()).unwrap().len(), 1);

        indexes.admit(&[claim(2, 2)]);
        indexes.wait_caught_up().unwrap();
        assert_eq!(held.feed.after(&VersionVector::default()).unwrap().len(), 1);
        assert_eq!(
            indexes
                .load()
                .feed
                .after(&VersionVector::default())
                .unwrap()
                .len(),
            2
        );

        // Clone fallback: a second publish while the Arc is still held must
        // finish and leave the published tip consistent.
        indexes.admit(&[claim(3, 3)]);
        indexes.wait_caught_up().unwrap();
        assert_eq!(held.feed.after(&VersionVector::default()).unwrap().len(), 1);
        assert_eq!(
            indexes
                .load()
                .feed
                .after(&VersionVector::default())
                .unwrap()
                .len(),
            3
        );
    }

    #[test]
    fn a_large_place_batch_is_visible_after_admit() {
        use crate::claim::Endpoint;
        use crate::kind::{Directionality, KIND_PLACE, Polarity, Role};
        use infinite_db_vkey::codec;
        use infinite_db_vkey::key::Lane;

        fn bits(value: u16) -> Vec<bool> {
            (0..8)
                .rev()
                .map(|shift| ((value >> shift) & 1) == 1)
                .collect()
        }
        fn point(xs: u16, ys: u16, zs: u16) -> VectorKey {
            VectorKey::new(vec![
                Lane::from_bools(&bits(xs), true),
                Lane::from_bools(&bits(ys), true),
                Lane::from_bools(&bits(zs), true),
            ])
        }
        let selective = point(0, 0, 0);
        let mut claims = Vec::with_capacity(4_096);
        for index in 0..4_096u128 {
            let key = if index % 8 == 0 {
                selective.clone()
            } else {
                point(
                    (index as u16) % 200,
                    (index as u16) / 3,
                    (index as u16) % 17 + 1,
                )
            };
            let mut payload = vec![1];
            payload.extend_from_slice(&3u16.to_le_bytes());
            payload.extend_from_slice(&codec::encode(&key));
            claims.push(
                Claim::new(
                    NodeId::from_raw(index + 1),
                    RevisionId::legacy(index as u64 + 1),
                    SpaceId(1),
                    Kind::new(KIND_PLACE),
                )
                .with_directionality(Directionality::Directed)
                .with_endpoints(vec![
                    Endpoint::new(Role::new("container"), NodeId::from_raw(1))
                        .with_polarity(Polarity::Tail),
                    Endpoint::new(Role::new("child"), NodeId::from_raw(index + 10_001))
                        .with_polarity(Polarity::Head),
                ])
                .with_payload(payload),
            );
        }
        let indexes = Indexes::empty();
        indexes.admit(&claims);
        indexes.wait_caught_up().unwrap();
        let hits = indexes
            .load()
            .chart
            .cell_candidates(NodeId::from_raw(1), &selective);
        assert_eq!(hits.len(), 512, "got {}", hits.len());
        assert_eq!(
            indexes
                .load()
                .feed
                .after(&VersionVector::default())
                .unwrap()
                .len(),
            4_096
        );
    }
}
