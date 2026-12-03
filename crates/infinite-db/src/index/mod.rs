//! Storage-owned indexes. Rebuilt from claims. Not a reader registration list.
//!
//! ```compile_fail
//! use infinite_db::derivation::DerivationBus;
//! ```

pub mod chart;
pub mod feed;
pub mod incidence;
pub mod judgment;

use std::sync::Arc;

use arc_swap::ArcSwap;
use infinite_db_vkey::order::Order;
use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::claim::Claim;
use crate::derivation::event::ClaimEvent;
use crate::derivation::{DerivationBackpressurePolicy, DerivationBus};
use crate::feed::{FeedError, FeedStream};
use crate::ids::NodeId;
use crate::kind::Polarity;
use crate::sealed_cut::SealedCut;
use crate::session::VersionVector;
use crate::void::{Presence, classify_presence};
use crate::write::Database;

/// The bus subscribers. The id index lives with the blocks and is not one of these.
pub const CLOSED_SUBSCRIBERS: [&str; 4] = crate::derivation::CLOSED_SUBSCRIBERS;

#[derive(Clone)]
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
}

pub struct Indexes {
    state: ArcSwap<IndexState>,
    bus: std::sync::Mutex<DerivationBus>,
}

impl Indexes {
    pub(crate) fn empty() -> Self {
        Self {
            state: ArcSwap::from_pointee(IndexState::from_claims(&[])),
            bus: std::sync::Mutex::new(DerivationBus::new(DerivationBackpressurePolicy::default())),
        }
    }

    pub(crate) fn rebuild(&self, claims: &[Claim]) {
        self.state.store(Arc::new(IndexState::from_claims(claims)));
    }

    pub(crate) fn admit(&self, claims: &[Claim]) {
        for claim in claims {
            let event = ClaimEvent::from_claim(claim);
            if let Ok(mut bus) = self.bus.lock() {
                let _ = bus.check_backpressure(event.session, event.revision);
                bus.begin(&event);
            }
        }
        self.state.rcu(|state| {
            let mut next = IndexState::clone(state);
            next.admit(claims);
            next
        });
        for claim in claims {
            let event = ClaimEvent::from_claim(claim);
            if let Ok(bus) = self.bus.lock() {
                bus.retire(&event);
            }
        }
    }

    pub(crate) fn persist(&self, root: &std::path::Path) -> std::io::Result<()> {
        let state = self.state.load();
        persist_state(root, &state)
    }

    fn load(&self) -> arc_swap::Guard<Arc<IndexState>> {
        self.state.load()
    }

    pub(crate) fn set_floor(&self, floor: &VersionVector) {
        self.state.rcu(|state| {
            let mut next = IndexState::clone(state);
            next.feed.set_floor(floor);
            next
        });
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

    pub fn chart_cell(&self, container: NodeId, cell: &VectorKey) -> Vec<NodeId> {
        self.indexes
            .load()
            .chart
            .cell_candidates(container, cell)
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
        let history: Vec<Claim> = self
            .export_claims()
            .into_iter()
            .filter(|claim| claim.id() == id && cut.admits(claim))
            .collect();
        classify_presence(&history)
    }

    pub fn subscribe(&self, cursor: &VersionVector) -> Result<FeedStream, FeedError> {
        match self.indexes.load().feed.after(cursor) {
            Ok(claims) => Ok(FeedStream::from_claims(claims)),
            Err(oldest) => Err(FeedError::BehindRetention {
                oldest_available: oldest,
            }),
        }
    }

    pub fn bootstrap(&self, cut: &SealedCut) -> Result<(Vec<Claim>, FeedStream), FeedError> {
        let mut snapshot: Vec<Claim> = self
            .export_claims()
            .into_iter()
            .filter(|claim| cut.admits(claim))
            .collect();
        snapshot.sort_by_key(|claim| (claim.session().0, claim.revision(), claim.id()));
        let stream = self.subscribe(cut.vector())?;
        Ok((snapshot, stream))
    }

    pub fn set_feed_floor(
        &self,
        floor: VersionVector,
    ) -> Result<(), crate::engine_error::EngineError> {
        self.indexes.set_floor(&floor);
        self.indexes.persist(&self.root)?;
        Ok(())
    }

    pub fn rebuild_indexes(&self) -> Result<(), crate::engine_error::EngineError> {
        self.indexes.rebuild(&self.export_claims());
        self.indexes.persist(&self.root)?;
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

fn persist_state(root: &std::path::Path, state: &IndexState) -> std::io::Result<()> {
    let dir = root.join("indexes");
    std::fs::create_dir_all(&dir)?;
    std::fs::write(
        dir.join("incidence.bin"),
        encode_incidence(&state.incidence),
    )?;
    std::fs::write(dir.join("chart.bin"), encode_chart(&state.chart))?;
    std::fs::write(dir.join("judgment.bin"), encode_judgment(&state.judgment))?;
    std::fs::write(dir.join("feed.bin"), encode_feed(&state.feed))?;
    std::fs::write(dir.join("layout.bin"), encode_layout(&state.feed))?;
    Ok(())
}

fn encode_incidence(index: &incidence::IncidenceIndex) -> Vec<u8> {
    let mut rows: Vec<_> = index.iter().cloned().collect();
    rows.sort_by_key(|row| (row.node, row.claim, polarity_tag(row.polarity)));
    let mut out = Vec::new();
    for row in rows {
        out.extend_from_slice(&row.node.raw().to_le_bytes());
        out.extend_from_slice(&row.claim.raw().to_le_bytes());
        out.push(polarity_tag(row.polarity));
        out.extend_from_slice(&row.space.0.to_le_bytes());
        out.extend_from_slice(&row.revision.stamp().pack().to_le_bytes());
    }
    out
}

fn encode_chart(index: &chart::ChartIndex) -> Vec<u8> {
    let mut hits = index.hits();
    hits.sort_by_key(|hit| (hit.container, hit.claim));
    let mut out = Vec::new();
    for hit in hits {
        out.extend_from_slice(&hit.container.raw().to_le_bytes());
        out.extend_from_slice(&hit.claim.raw().to_le_bytes());
        let key = infinite_db_vkey::codec::encode(&hit.key);
        out.extend_from_slice(&(key.len() as u32).to_le_bytes());
        out.extend_from_slice(&key);
    }
    out
}

fn encode_judgment(index: &judgment::JudgmentIndex) -> Vec<u8> {
    let mut rows = Vec::new();
    for subject in index.subjects() {
        for hit in index.for_subject(subject) {
            rows.push((subject, hit.claim, hit.subject.revision));
        }
    }
    rows.sort();
    let mut out = Vec::new();
    for (subject, claim, revision) in rows {
        out.extend_from_slice(&subject.raw().to_le_bytes());
        out.extend_from_slice(&claim.raw().to_le_bytes());
        out.extend_from_slice(&revision.stamp().pack().to_le_bytes());
    }
    out
}

fn encode_feed(index: &feed::FeedIndex) -> Vec<u8> {
    let Ok(claims) = index.after(&VersionVector::default()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for claim in claims {
        out.extend_from_slice(&claim.session().0.to_le_bytes());
        out.extend_from_slice(&claim.revision().stamp().pack().to_le_bytes());
        out.extend_from_slice(&claim.id().raw().to_le_bytes());
    }
    out
}

fn encode_layout(index: &feed::FeedIndex) -> Vec<u8> {
    let floor = index.floor_vector();
    let mut out = vec![0u8];
    out.extend_from_slice(&(floor.0.len() as u32).to_le_bytes());
    for (session, revision) in &floor.0 {
        out.extend_from_slice(&session.0.to_le_bytes());
        out.extend_from_slice(&revision.stamp().pack().to_le_bytes());
    }
    out
}

fn polarity_tag(polarity: Polarity) -> u8 {
    match polarity {
        Polarity::Tail => 1,
        Polarity::Head => 2,
        Polarity::Neutral => 0,
    }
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
