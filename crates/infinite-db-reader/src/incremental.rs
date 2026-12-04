//! Feed-driven views (R21, INV-R-REBUILD).
//!
//! State is a join-semilattice keyed by claim id. Tombstones are values and
//! are filtered when the view is read, so chunk order, chunk size, and
//! duplicate delivery cannot change the answer. Incidence is updated per
//! changed id. A saved cursor stores that lattice; resume bootstraps only
//! when the feed has dropped the cursor.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use infinite_db::claim::Claim;
use infinite_db::claim_codec;
use infinite_db::reader_sdk::FeedConsumer;
use infinite_db::sealed_cut::SealedCut;
use infinite_db::session::VersionVector;
use infinite_db::{FeedError, InfiniteDb, NodeId};

use crate::ReaderError;
use crate::claim_graph::ClaimGraph;
use crate::profile::Profile;
use crate::source::{join_claim, visible};

/// What to do when the feed cursor is rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedAction {
    /// Merge the chunk into the view.
    Apply,
    /// The cursor fell behind retention. Bootstrap again.
    Rebuild,
}

/// Map a feed error to an action.
pub fn on_feed_error(err: &FeedError) -> FeedAction {
    match err {
        FeedError::BehindRetention { .. } => FeedAction::Rebuild,
        FeedError::NotCaughtUp => FeedAction::Rebuild,
    }
}

/// A link graph kept in step with a feed.
#[derive(Debug, Clone)]
pub struct IncrementalGraph {
    profile: Profile,
    by_id: BTreeMap<NodeId, Claim>,
    explicit: BTreeSet<NodeId>,
    graph: ClaimGraph,
    cursor: VersionVector,
    bootstraps: u64,
}

impl IncrementalGraph {
    fn empty(profile: Profile) -> Self {
        let graph = ClaimGraph::from_claims(&[], &profile);
        Self {
            profile,
            by_id: BTreeMap::new(),
            explicit: BTreeSet::new(),
            graph,
            cursor: VersionVector::default(),
            bootstraps: 0,
        }
    }

    /// Cold build at `cut`.
    pub fn bootstrap(
        db: &InfiniteDb,
        profile: Profile,
        cut: &SealedCut,
    ) -> Result<Self, ReaderError> {
        let (base, _) = db.bootstrap(cut)?;
        let mut view = Self::from_claims(profile, base);
        view.cursor = cut.vector().clone();
        view.bootstraps = 1;
        Ok(view)
    }

    /// How many times this value was built by [`Self::bootstrap`].
    pub fn bootstraps(&self) -> u64 {
        self.bootstraps
    }

    /// Build from claims the caller already has. Used by the rebuild property.
    pub fn from_claims(profile: Profile, claims: Vec<Claim>) -> Self {
        let mut view = Self::empty(profile);
        view.apply(&claims);
        view
    }

    /// Merge one chunk. Tombstones stay in the join. Only changed ids touch incidence.
    pub fn apply(&mut self, chunk: &[Claim]) {
        let mut changed = Vec::new();
        for claim in chunk {
            let seen = self
                .cursor
                .get(claim.session())
                .unwrap_or(infinite_db::RevisionId::ZERO);
            if claim.revision() > seen {
                self.cursor.0.insert(claim.session(), claim.revision());
            }
            let replaces = self
                .by_id
                .get(&claim.id())
                .is_none_or(|current| crate::source::claim_beats(claim, current));
            if replaces {
                join_claim(&mut self.by_id, claim);
                changed.push(claim.id());
            }
        }
        for id in changed {
            let claim = self.by_id.get(&id).cloned().expect("just inserted");
            self.graph.retract(id);
            self.explicit.remove(&id);
            if !claim.tombstone() {
                self.graph.admit_one(&claim, &self.profile, &mut self.explicit);
            }
        }
        self.graph.finish_index();
        self.graph.sync_nodes(&self.explicit);
    }

    /// The link graph of the claims merged so far.
    pub fn view(&self) -> ClaimGraph {
        self.graph.clone()
    }

    /// Claims currently visible. Tombstones are omitted.
    pub fn claims(&self) -> Vec<Claim> {
        visible(&self.by_id)
    }

    /// Cursor past the last applied revision.
    pub fn cursor(&self) -> &VersionVector {
        &self.cursor
    }

    /// Persist the cursor and the claim join, tombstones included.
    pub fn save_cursor(&self, path: &Path) -> std::io::Result<()> {
        FeedConsumer::new(self.cursor.clone()).save_cursor(path)?;
        let mut bytes = Vec::new();
        let claims: Vec<&Claim> = self.by_id.values().collect();
        bytes.extend_from_slice(&(claims.len() as u32).to_le_bytes());
        for claim in claims {
            let encoded = claim_codec::encode_claim(claim);
            bytes.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&encoded);
        }
        std::fs::write(lattice_path(path), bytes)
    }

    /// Load a cursor and pull whatever the feed still has.
    ///
    /// When `subscribe` accepts the cursor, the saved join is restored and
    /// the tail is applied. `cut` is used only if the cursor is behind
    /// retention. A stale `cut` does not drop claims the cursor already has.
    pub fn resume(
        db: &InfiniteDb,
        profile: Profile,
        path: &Path,
        cut: &SealedCut,
    ) -> Result<Self, ReaderError> {
        let loaded = FeedConsumer::load_cursor(path).map_err(ReaderError::Io)?;
        let cursor = loaded.cursor().clone();
        let saved = read_lattice(path)?;
        match db.subscribe(&cursor) {
            Ok(mut stream) => {
                let mut view = Self::from_claims(profile, saved);
                view.cursor = cursor;
                view.bootstraps = 0;
                view.apply(&stream.next_chunk(usize::MAX));
                Ok(view)
            }
            Err(err) => match on_feed_error(&err) {
                FeedAction::Rebuild => Self::bootstrap(db, profile, cut),
                FeedAction::Apply => Err(err.into()),
            },
        }
    }
}

fn lattice_path(path: &Path) -> std::path::PathBuf {
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "cursor".into());
    path.with_file_name(format!("{name}.lattice"))
}

fn read_lattice(path: &Path) -> Result<Vec<Claim>, ReaderError> {
    let bytes = std::fs::read(lattice_path(path)).map_err(ReaderError::Io)?;
    if bytes.len() < 4 {
        return Err(ReaderError::BadEncoding("short lattice".into()));
    }
    let count = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    let mut at = 4;
    let mut claims = Vec::with_capacity(count);
    for _ in 0..count {
        if at + 4 > bytes.len() {
            return Err(ReaderError::BadEncoding("short lattice".into()));
        }
        let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
        at += 4;
        if at + len > bytes.len() {
            return Err(ReaderError::BadEncoding("short lattice".into()));
        }
        let claim = claim_codec::decode_claim(&bytes[at..at + len])
            .map_err(|err| ReaderError::BadEncoding(err.to_string()))?;
        at += len;
        claims.push(claim);
    }
    Ok(claims)
}
