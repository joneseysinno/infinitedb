//! Storage-owned indexes. Rebuilt from claims. Not a reader registration list.
//!
//! Incidence, chart, judgment, and feed maintenance run on one derivation
//! thread. A commit sends the batch and does not take a lock shared with
//! writers of unrelated ids. Readers of a sealed cut wait until that thread
//! has applied every batch submitted so far.
//!
//! ```compile_fail
//! use infinite_db::derivation::DerivationBus;
//! ```

pub mod chart;
pub mod feed;
pub mod incidence;
pub mod judgment;

use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use infinite_db_vkey::order::Order;
use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::claim::Claim;
use crate::derivation::event::ClaimEvent;
use crate::derivation::{DerivationBackpressurePolicy, DerivationBus};
use crate::feed::{FeedError, FeedStream};
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::kind::Polarity;
use crate::sealed_cut::SealedCut;
use crate::session::VersionVector;
use crate::void::{Presence, classify_presence};
use crate::write::Database;

/// The bus subscribers. The id index lives with the blocks and is not one of these.
pub const CLOSED_SUBSCRIBERS: [&str; 4] = crate::derivation::CLOSED_SUBSCRIBERS;

struct IndexState {
    incidence: incidence::IncidenceIndex,
    chart: chart::ChartIndex,
    judgment: judgment::JudgmentIndex,
    feed: feed::FeedIndex,
    applied_batches: u64,
    applied: BTreeMap<u32, RevisionId>,
}

impl IndexState {
    fn from_claims(claims: &[Claim]) -> Self {
        Self {
            incidence: incidence::IncidenceIndex::from_claims(claims),
            chart: chart::ChartIndex::from_claims(claims),
            judgment: judgment::JudgmentIndex::from_claims(claims),
            feed: feed::FeedIndex::from_claims(claims),
            applied_batches: 0,
            applied: BTreeMap::new(),
        }
    }

    fn admit(&mut self, claims: &[Claim]) {
        for claim in claims {
            self.incidence.admit_one(claim);
            self.chart.admit_one(claim);
            self.feed.admit_one(claim);
        }
        self.judgment.admit(claims);
        for claim in claims {
            self.applied
                .entry(claim.session().0)
                .and_modify(|current| {
                    if claim.revision() > *current {
                        *current = claim.revision();
                    }
                })
                .or_insert(claim.revision());
        }
        self.applied_batches = self.applied_batches.saturating_add(1);
    }
}

enum Cmd {
    Admit(Vec<Claim>, Sender<()>),
    Floor(VersionVector, Sender<()>),
    Rebuild(Vec<Claim>, Sender<()>),
    Shutdown,
}

pub struct Indexes {
    state: Arc<RwLock<IndexState>>,
    tx: Sender<Cmd>,
    submitted: Arc<AtomicU64>,
    join: Option<JoinHandle<()>>,
}

impl Indexes {
    pub(crate) fn empty() -> Self {
        let state = Arc::new(RwLock::new(IndexState::from_claims(&[])));
        let (tx, rx) = mpsc::channel();
        let worker_state = Arc::clone(&state);
        let join = thread::Builder::new()
            .name("index-derive".into())
            .spawn(move || derivation_thread(rx, worker_state))
            .expect("derivation thread");
        Self {
            state,
            tx,
            submitted: Arc::new(AtomicU64::new(0)),
            join: Some(join),
        }
    }

    pub(crate) fn rebuild(&self, claims: &[Claim]) {
        self.submit(Cmd::Rebuild(claims.to_vec(), mpsc::channel().0));
    }

    pub(crate) fn admit(&self, claims: &[Claim]) {
        if claims.is_empty() {
            return;
        }
        self.submit(Cmd::Admit(claims.to_vec(), mpsc::channel().0));
    }

    pub(crate) fn set_floor(&self, floor: &VersionVector) {
        self.submit(Cmd::Floor(floor.clone(), mpsc::channel().0));
    }

    fn submit(&self, cmd: Cmd) {
        let (done_tx, done_rx) = mpsc::channel();
        let cmd = match cmd {
            Cmd::Admit(claims, _) => Cmd::Admit(claims, done_tx),
            Cmd::Floor(floor, _) => Cmd::Floor(floor, done_tx),
            Cmd::Rebuild(claims, _) => Cmd::Rebuild(claims, done_tx),
            Cmd::Shutdown => Cmd::Shutdown,
        };
        self.submitted.fetch_add(1, Ordering::Release);
        self.tx
            .send(cmd)
            .expect("derivation thread stopped before the batch was sent");
        done_rx
            .recv()
            .expect("derivation thread stopped before the batch was applied");
    }

    /// Block until every batch submitted so far has been applied.
    /// Sealed reads use this. Live reads do not.
    pub(crate) fn wait_caught_up(&self) {
        let target = self.submitted.load(Ordering::Acquire);
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let applied = self
                .state
                .read()
                .unwrap_or_else(|poison| poison.into_inner())
                .applied_batches;
            if applied >= target || Instant::now() >= deadline {
                return;
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    pub(crate) fn persist_floor(&self, root: &Path) -> io::Result<()> {
        let state = self
            .state
            .read()
            .unwrap_or_else(|poison| poison.into_inner());
        write_floor(root, &state.feed.floor_vector())
    }

    fn load(&self) -> std::sync::RwLockReadGuard<'_, IndexState> {
        self.state
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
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

fn derivation_thread(rx: Receiver<Cmd>, state: Arc<RwLock<IndexState>>) {
    let mut bus = DerivationBus::new(DerivationBackpressurePolicy::default());
    while let Ok(cmd) = rx.recv() {
        match cmd {
            Cmd::Shutdown => break,
            Cmd::Admit(claims, done) => {
                let mut guard = state.write().unwrap_or_else(|poison| poison.into_inner());
                apply_bus(&mut bus, &claims);
                guard.admit(&claims);
                drop(guard);
                let _ = done.send(());
            }
            Cmd::Floor(floor, done) => {
                let mut guard = state.write().unwrap_or_else(|poison| poison.into_inner());
                guard.feed.set_floor(&floor);
                guard.applied_batches = guard.applied_batches.saturating_add(1);
                drop(guard);
                let _ = done.send(());
            }
            Cmd::Rebuild(claims, done) => {
                let mut guard = state.write().unwrap_or_else(|poison| poison.into_inner());
                let floor = guard.feed.floor_vector();
                let batches = guard.applied_batches.saturating_add(1);
                *guard = IndexState::from_claims(&claims);
                guard.feed.set_floor(&floor);
                guard.applied_batches = batches;
                for claim in &claims {
                    guard
                        .applied
                        .entry(claim.session().0)
                        .and_modify(|current| {
                            if claim.revision() > *current {
                                *current = claim.revision();
                            }
                        })
                        .or_insert(claim.revision());
                }
                drop(guard);
                let _ = done.send(());
            }
        }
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
    pub fn incident(&self, node: NodeId, polarity: Option<Polarity>) -> Vec<(NodeId, Polarity)> {
        self.indexes
            .load()
            .incidence
            .incident(node, polarity)
            .into_iter()
            .map(|row| (row.claim, row.polarity))
            .collect()
    }

    pub fn incident_sealed(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        cut: &SealedCut,
    ) -> Vec<(NodeId, Polarity)> {
        self.indexes.wait_caught_up();
        self.indexes
            .load()
            .incidence
            .incident_at(node, polarity, |session, revision| {
                cut.admits_revision(session, revision)
            })
            .into_iter()
            .map(|row| (row.claim, row.polarity))
            .collect()
    }

    pub fn chart_cell(&self, container: NodeId, cell: &VectorKey) -> Vec<NodeId> {
        self.indexes
            .load()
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
    ) -> Vec<NodeId> {
        self.indexes.wait_caught_up();
        self.indexes
            .load()
            .chart
            .cell_candidates_at(container, cell, |session, revision| {
                cut.admits_revision(session, revision)
            })
            .into_iter()
            .map(|hit| hit.claim)
            .collect()
    }

    pub fn chart_box(&self, container: NodeId, region: &BoxQuery) -> Vec<NodeId> {
        self.indexes
            .load()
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
    ) -> Vec<NodeId> {
        self.indexes.wait_caught_up();
        self.indexes
            .load()
            .chart
            .box_candidates_at(container, region, |session, revision| {
                cut.admits_revision(session, revision)
            })
            .into_iter()
            .map(|hit| hit.claim)
            .collect()
    }

    pub fn chart_block_order(&self, container: NodeId, order: Order) -> Vec<VectorKey> {
        self.indexes.load().chart.block_order(container, order)
    }

    pub fn judgments_for(&self, node: NodeId) -> Vec<NodeId> {
        self.indexes
            .load()
            .judgment
            .for_subject(node)
            .into_iter()
            .map(|hit| hit.claim)
            .collect()
    }

    pub fn judgments_at_key(&self, key: &VectorKey) -> Vec<NodeId> {
        let state = self.indexes.load();
        let keys = state.chart.keys_by_subject();
        state
            .judgment
            .at_key(key, |node| keys.get(&node).cloned())
            .into_iter()
            .map(|hit| hit.claim)
            .collect()
    }

    pub fn judgment_subjects(&self) -> Vec<NodeId> {
        self.indexes.load().judgment.subjects()
    }

    /// Presence of a place claim id at a sealed cut. Not monotone.
    ///
    /// ```compile_fail
    /// use infinite_db::{Database, NodeId};
    /// fn demo(db: &Database) {
    ///     let _ = db.presence(NodeId::from_raw(1));
    /// }
    /// ```
    pub fn presence(&self, id: NodeId, cut: &SealedCut) -> Presence {
        self.indexes.wait_caught_up();
        let history: Vec<Claim> = self
            .claims_for(id)
            .into_iter()
            .filter(|claim| cut.admits(claim))
            .collect();
        classify_presence(&history)
    }

    pub fn subscribe(&self, cursor: &VersionVector) -> Result<FeedStream, FeedError> {
        let state = Arc::clone(&self.indexes.state);
        let claims = {
            let guard = state.read().unwrap_or_else(|poison| poison.into_inner());
            match guard.feed.after(cursor) {
                Ok(claims) => claims,
                Err(oldest) => {
                    return Err(FeedError::BehindRetention {
                        oldest_available: oldest,
                    });
                }
            }
        };
        let cursor = advance_cursor(cursor, &claims);
        let pull_state = Arc::clone(&state);
        let pull = Box::new(move |cursor: &VersionVector| {
            let guard = pull_state
                .read()
                .unwrap_or_else(|poison| poison.into_inner());
            guard.feed.after(cursor).unwrap_or_default()
        });
        Ok(FeedStream::following(claims, cursor, pull))
    }

    pub fn bootstrap(&self, cut: &SealedCut) -> Result<(Vec<Claim>, FeedStream), FeedError> {
        self.indexes.wait_caught_up();
        let mut snapshot = self
            .indexes
            .load()
            .feed
            .admitted(|claim| cut.admits(claim));
        snapshot.sort_by_key(|claim| (claim.session().0, claim.revision(), claim.id()));
        let stream = self.subscribe(cut.vector())?;
        Ok((snapshot, stream))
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
            claim
                .endpoints()
                .iter()
                .any(|endpoint| endpoint.polarity() == Polarity::Tail && endpoint.node() == container)
        })
        .filter(|claim| {
            place_key(claim.payload())
                .is_some_and(|key| prefix_overlap(cell, &key) || prefix_overlap(&key, cell))
        })
        .map(Claim::id)
        .collect();
    ids.sort();
    ids.dedup();
    ids
}
