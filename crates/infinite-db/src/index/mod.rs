//! Storage-owned indexes. Rebuilt from claims. Not a reader registration list.
//!
//! Incidence, chart, judgment, and feed maintenance run on one derivation
//! thread. A commit enqueues the batch after the WAL and the shard publish
//! are durable, then waits until that batch has been applied (D-050-18).
//! The thread applies each batch to a private working copy, then publishes
//! an `Arc` through `ArcSwap`. The maps and the chart trie share structure,
//! so that publish does not copy the claims. Row lists inside those maps
//! are reference-counted: a publish bumps counters, and a write copies only
//! the list it appends to. A live index read waits until every published
//! batch has been applied, then loads that snapshot. A sealed read waits
//! until every submitted batch has been applied, and returns an error if
//! the deadline passes first.
//!
//! ```compile_fail
//! use infinite_db::derivation::DerivationBus;
//! ```

pub mod chart;
pub mod feed;
pub mod incidence;
pub mod judgment;
pub(crate) mod shared_vec;

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use infinite_db_vkey::order::Order;
use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::claim::Claim;
use crate::derivation::event::ClaimEvent;
use crate::derivation::{DerivationBackpressurePolicy, DerivationBus};
use crate::feed::{FeedError, FeedStream};
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::kind::{Kind, Polarity};
use crate::sealed_cut::SealedCut;
use crate::session::VersionVector;
use crate::void::{Presence, classify_presence};
use crate::write::Database;

/// The bus subscribers. The id index lives with the blocks and is not one of these.
pub const CLOSED_SUBSCRIBERS: [&str; 4] = crate::derivation::CLOSED_SUBSCRIBERS;

#[derive(Clone, Default)]
struct IndexState {
    incidence: incidence::IncidenceIndex,
    chart: chart::ChartIndex,
    judgment: judgment::JudgmentIndex,
    feed: feed::FeedIndex,
}

impl IndexState {
    fn from_claims(claims: &[Claim]) -> Self {
        Self {
            incidence: incidence::IncidenceIndex::from_claims(claims),
            chart: chart::ChartIndex::from_claims(claims),
            judgment: judgment::JudgmentIndex::from_claims(claims),
            feed: feed::FeedIndex::from_claims(claims),
        }
    }

    fn admit(&mut self, claims: &[Claim]) {
        for claim in claims {
            self.incidence.admit_one(claim);
            self.chart.admit_one(claim);
            self.feed.admit_one(claim);
        }
        self.judgment.admit(claims);
    }

    fn set_floor(&mut self, floor: &VersionVector) {
        self.feed.set_floor(floor);
        self.chart.set_floor(floor);
    }
}

enum Cmd {
    Admit(Vec<Claim>),
    Floor(VersionVector, mpsc::Sender<()>),
    Rebuild(Vec<Claim>, mpsc::Sender<()>),
    Shutdown,
}

pub struct Indexes {
    state: Arc<ArcSwap<IndexState>>,
    tx: SyncSender<Cmd>,
    submitted: Arc<AtomicU64>,
    progress: Arc<IndexProgress>,
    join: Option<JoinHandle<()>>,
}

/// Applied-batch counter. Waiters sleep on the condvar so a commit does
/// not sit on the Windows timer quantum after the derivation thread finishes.
struct IndexProgress {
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

    fn note_applied(&self) {
        self.applied.fetch_add(1, Ordering::Release);
        let _guard = self
            .lock
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        self.ready.notify_all();
    }
}

impl Indexes {
    pub(crate) fn empty() -> Self {
        let state = Arc::new(ArcSwap::from_pointee(IndexState::default()));
        // Bounded so a writer that outruns derivation blocks instead of
        // queueing every claim. The slot frees when the thread takes the
        // batch, which is after the previous batch has been applied.
        let (tx, rx) = mpsc::sync_channel(64);
        let worker_state = Arc::clone(&state);
        let progress = Arc::new(IndexProgress::new());
        let worker_progress = Arc::clone(&progress);
        let join = thread::Builder::new()
            .name("index-derive".into())
            .spawn(move || derivation_thread(rx, worker_state, worker_progress))
            .expect("derivation thread");
        Self {
            state,
            tx,
            submitted: Arc::new(AtomicU64::new(0)),
            progress,
            join: Some(join),
        }
    }

    pub(crate) fn rebuild(&self, claims: &[Claim]) {
        let (done_tx, done_rx) = mpsc::channel();
        self.enqueue(Cmd::Rebuild(claims.to_vec(), done_tx));
        done_rx
            .recv()
            .expect("derivation thread stopped before the rebuild was applied");
    }

    /// Enqueue. `commit` waits until this batch has been applied.
    pub(crate) fn admit(&self, claims: &[Claim]) {
        if claims.is_empty() {
            return;
        }
        self.enqueue(Cmd::Admit(claims.to_vec()));
    }

    pub(crate) fn set_floor(&self, floor: &VersionVector) {
        let (done_tx, done_rx) = mpsc::channel();
        self.enqueue(Cmd::Floor(floor.clone(), done_tx));
        done_rx
            .recv()
            .expect("derivation thread stopped before the floor was applied");
    }

    fn enqueue(&self, cmd: Cmd) {
        self.submitted.fetch_add(1, Ordering::Release);
        self.tx
            .send(cmd)
            .expect("derivation thread stopped before the batch was sent");
    }

    /// Block until every batch submitted so far has been applied.
    /// Live index reads, sealed reads, and `commit` use this.
    pub(crate) fn wait_caught_up(&self) -> Result<(), crate::engine_error::EngineError> {
        self.wait_caught_up_for(Duration::from_secs(30))
    }

    pub(crate) fn wait_caught_up_for(
        &self,
        deadline: Duration,
    ) -> Result<(), crate::engine_error::EngineError> {
        wait_counts(&self.submitted, &self.progress, deadline)
    }

    pub(crate) fn persist_floor(&self, root: &Path) -> io::Result<()> {
        write_floor(root, &self.load().feed.floor_vector())
    }

    fn load(&self) -> Arc<IndexState> {
        self.state.load_full()
    }

    fn load_for_live_read(&self) -> Arc<IndexState> {
        let _ = self.wait_caught_up();
        self.load()
    }
}

impl Drop for Indexes {
    fn drop(&mut self) {
        let _ = self.tx.send(Cmd::Shutdown);
        if let Some(handle) = self.join.take() {
            let _ = handle.join();
        }
    }
}

fn derivation_thread(
    rx: Receiver<Cmd>,
    published: Arc<ArcSwap<IndexState>>,
    progress: Arc<IndexProgress>,
) {
    let mut bus = DerivationBus::new(DerivationBackpressurePolicy::default());
    let mut working = IndexState::default();
    while let Ok(cmd) = rx.recv() {
        match cmd {
            Cmd::Shutdown => break,
            Cmd::Admit(claims) => {
                apply_bus(&mut bus, &claims);
                working.admit(&claims);
                publish(published.as_ref(), &working);
                progress.note_applied();
            }
            Cmd::Floor(floor, done) => {
                working.set_floor(&floor);
                publish(published.as_ref(), &working);
                progress.note_applied();
                let _ = done.send(());
            }
            Cmd::Rebuild(claims, done) => {
                let floor = working.feed.floor_vector();
                working = IndexState::from_claims(&claims);
                working.set_floor(&floor);
                publish(published.as_ref(), &working);
                progress.note_applied();
                let _ = done.send(());
            }
        }
    }
}

/// Publish a snapshot that shares unchanged structure with `working`.
fn publish(published: &ArcSwap<IndexState>, working: &IndexState) {
    published.store(Arc::new(working.clone()));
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
    pub fn incident(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        kind: Option<&Kind>,
    ) -> Vec<(NodeId, Polarity)> {
        self.indexes
            .load_for_live_read()
            .incidence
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
        self.indexes.wait_caught_up()?;
        Ok(self
            .indexes
            .load()
            .incidence
            .incident_at(node, polarity, kind, |session, revision| {
                cut.admits_revision(session, revision)
            })
            .into_iter()
            .map(|row| (row.claim, row.polarity))
            .collect())
    }

    pub fn chart_cell(&self, container: NodeId, cell: &VectorKey) -> Vec<NodeId> {
        self.indexes
            .load_for_live_read()
            .chart
            .cell_candidates(container, cell)
            .into_iter()
            .map(|hit| hit.claim)
            .collect()
    }

    pub fn chart_cell_sealed(
        &self,
        container: NodeId,
        cell: &VectorKey,
        cut: &SealedCut,
    ) -> Result<Vec<NodeId>, crate::engine_error::EngineError> {
        self.indexes.wait_caught_up()?;
        let state = self.indexes.load();
        match state
            .chart
            .cell_candidates_at(container, cell, |session, revision| {
                cut.admits_revision(session, revision)
            }) {
            Ok(hits) => Ok(hits.into_iter().map(|hit| hit.claim).collect()),
            Err(oldest) => Err(crate::engine_error::EngineError::BehindRetention {
                oldest_available: oldest,
            }),
        }
    }

    pub fn chart_box(&self, container: NodeId, region: &BoxQuery) -> Vec<NodeId> {
        self.indexes
            .load_for_live_read()
            .chart
            .box_candidates(container, region)
            .into_iter()
            .map(|hit| hit.claim)
            .collect()
    }

    pub fn chart_box_sealed(
        &self,
        container: NodeId,
        region: &BoxQuery,
        cut: &SealedCut,
    ) -> Result<Vec<NodeId>, crate::engine_error::EngineError> {
        self.indexes.wait_caught_up()?;
        let state = self.indexes.load();
        match state
            .chart
            .box_candidates_at(container, region, |session, revision| {
                cut.admits_revision(session, revision)
            }) {
            Ok(hits) => Ok(hits.into_iter().map(|hit| hit.claim).collect()),
            Err(oldest) => Err(crate::engine_error::EngineError::BehindRetention {
                oldest_available: oldest,
            }),
        }
    }

    pub fn chart_block_order(&self, container: NodeId, order: Order) -> Vec<VectorKey> {
        self.indexes
            .load_for_live_read()
            .chart
            .block_order(container, order)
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
        let state = self.indexes.load_for_live_read();
        let keys = state.chart.keys_by_subject();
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
        let history: Vec<Claim> = self
            .claims_for(id)
            .into_iter()
            .filter(|claim| cut.admits(claim))
            .collect();
        Ok(classify_presence(&history))
    }

    pub fn subscribe(&self, cursor: &VersionVector) -> Result<FeedStream, FeedError> {
        self.indexes
            .wait_caught_up()
            .map_err(|_| FeedError::NotCaughtUp)?;
        let claims = {
            let state = self.indexes.load();
            match state.feed.after(cursor) {
                Ok(claims) => claims,
                Err(oldest) => {
                    return Err(FeedError::BehindRetention {
                        oldest_available: oldest,
                    });
                }
            }
        };
        let cursor = advance_cursor(cursor, &claims);
        let pull_state = Arc::clone(&self.indexes.state);
        let submitted = Arc::clone(&self.indexes.submitted);
        let progress = Arc::clone(&self.indexes.progress);
        let pull = Box::new(move |cursor: &VersionVector| {
            let _ = wait_counts(&submitted, &progress, Duration::from_secs(30));
            pull_state
                .load_full()
                .feed
                .after(cursor)
                .unwrap_or_default()
        });
        Ok(FeedStream::following(claims, cursor, pull))
    }

    pub fn bootstrap(&self, cut: &SealedCut) -> Result<(Vec<Claim>, FeedStream), FeedError> {
        self.indexes
            .wait_caught_up()
            .map_err(|_| FeedError::NotCaughtUp)?;
        let mut snapshot = self.indexes.load().feed.admitted(|claim| cut.admits(claim));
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
        self.indexes.rebuild(&self.export_claims());
        self.indexes.persist_floor(&self.root)?;
        Ok(())
    }

    pub fn drop_indexes(&self) -> Result<(), crate::engine_error::EngineError> {
        let dir = self.root.join("indexes");
        if dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        self.indexes.rebuild(&[]);
        Ok(())
    }
}

fn wait_counts(
    submitted: &AtomicU64,
    progress: &IndexProgress,
    deadline: Duration,
) -> Result<(), crate::engine_error::EngineError> {
    let target = submitted.load(Ordering::Acquire);
    let deadline_at = Instant::now() + deadline;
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

fn advance_cursor(cursor: &VersionVector, claims: &[Claim]) -> VersionVector {
    let mut next = cursor.clone();
    for claim in claims {
        let seen = next.get(claim.session()).unwrap_or(RevisionId::ZERO);
        if claim.revision() > seen {
            next.0.insert(claim.session(), claim.revision());
        }
    }
    next
}

pub(crate) fn read_floor(root: &Path) -> VersionVector {
    let path = root.join("indexes").join("layout.bin");
    let Ok(bytes) = std::fs::read(path) else {
        return VersionVector::default();
    };
    decode_floor(&bytes)
}

fn write_floor(root: &Path, floor: &VersionVector) -> io::Result<()> {
    let dir = root.join("indexes");
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("layout.bin"), encode_floor(floor))
}

fn encode_floor(floor: &VersionVector) -> Vec<u8> {
    let mut out = vec![0u8];
    out.extend_from_slice(&(floor.0.len() as u32).to_le_bytes());
    for (session, revision) in &floor.0 {
        out.extend_from_slice(&session.0.to_le_bytes());
        out.extend_from_slice(&revision.stamp().pack().to_le_bytes());
    }
    out
}

fn decode_floor(bytes: &[u8]) -> VersionVector {
    if bytes.len() < 5 {
        return VersionVector::default();
    }
    let count = u32::from_le_bytes(bytes[1..5].try_into().unwrap_or([0; 4])) as usize;
    let mut vector = VersionVector::default();
    let mut offset = 5;
    for _ in 0..count {
        if offset + 4 + 16 > bytes.len() {
            break;
        }
        let session = u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap_or([0; 4]));
        offset += 4;
        let packed = u128::from_le_bytes(bytes[offset..offset + 16].try_into().unwrap_or([0; 16]));
        offset += 16;
        vector.0.insert(
            SessionId(session),
            RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(packed)),
        );
    }
    vector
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

    #[test]
    fn a_held_snapshot_stays_fixed_while_publish_advances() {
        let indexes = Indexes::empty();
        indexes.admit(&[claim(1, 1)]);
        indexes.wait_caught_up().unwrap();
        let held = indexes.load();
        assert_eq!(held.incidence.count(NodeId::from_raw(1), None, None), 0);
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
