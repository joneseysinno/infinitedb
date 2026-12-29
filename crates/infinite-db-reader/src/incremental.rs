//! Feed-driven views (R21, INV-R-REBUILD).
//!
//! State is a join-semilattice keyed by claim id. Tombstones are values and
//! are filtered when the view is read, so chunk order, chunk size, and
//! duplicate delivery cannot change the answer. Incidence is updated per
//! changed id. A saved cursor stores that lattice; resume bootstraps only
//! when the feed has dropped the cursor.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::path::Path;

use infinite_db::claim::Claim;
use infinite_db::claim_codec;
use infinite_db::reader_sdk::FeedConsumer;
use infinite_db::sealed_cut::SealedCut;
use infinite_db::session::VersionVector;
use infinite_db::{ClaimOrder, FeedError, InfiniteDb, NodeId, RevisionId, SessionId};

use crate::ReaderError;
use crate::claim_graph::ClaimGraph;
use crate::profile::Profile;
use crate::source::{join_claim, visible};

/// What to do when the feed cursor is rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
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
        // A feed error this reader does not know yet: bootstrapping again is
        // always correct.
        _ => FeedAction::Rebuild,
    }
}

/// Starts a saved graph. Its claims won by the ledger's order (D-R20).
const SAVED: &[u8; 4] = b"IDR2";
/// The same layout, from readers that compared equal times by session.
const SAVED_BEFORE: &[u8; 4] = b"IDR1";

/// A link graph kept in step with a feed.
#[derive(Debug, Clone)]
pub struct IncrementalGraph {
    profile: Profile,
    by_id: BTreeMap<NodeId, Claim>,
    explicit: BTreeSet<NodeId>,
    graph: ClaimGraph,
    cursor: VersionVector,
    bootstraps: u64,
    order: ClaimOrder,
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
            order: ClaimOrder::default(),
        }
    }

    /// Cold build at `cut`.
    pub fn bootstrap(
        db: &InfiniteDb,
        profile: Profile,
        cut: &SealedCut,
    ) -> Result<Self, ReaderError> {
        let (base, _) = db.bootstrap(cut)?;
        let mut view = Self::from_claims_in(profile, base, db.inner().claim_order());
        view.cursor = cut.vector().clone();
        view.bootstraps = 1;
        Ok(view)
    }

    /// How many times this value was built by [`Self::bootstrap`].
    pub fn bootstraps(&self) -> u64 {
        self.bootstraps
    }

    /// Build from claims the caller already has. Used by the rebuild property.
    ///
    /// [`Self::from_claims_in`] is for claims of a ledger that imports from
    /// others.
    pub fn from_claims(profile: Profile, claims: Vec<Claim>) -> Self {
        Self::from_claims_in(profile, claims, ClaimOrder::default())
    }

    /// [`Self::from_claims`] in the order of the ledger the claims are from,
    /// `db.claim_order()`, which later chunks are merged by too (D-R20).
    pub fn from_claims_in(profile: Profile, claims: Vec<Claim>, order: ClaimOrder) -> Self {
        let mut view = Self::empty(profile);
        view.order = order;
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
                self.cursor.insert(claim.session(), claim.revision());
            }
            if join_claim(&mut self.by_id, claim, &self.order) {
                changed.push(claim.id());
            }
        }
        for id in changed {
            let claim = self.by_id.get(&id).cloned().expect("just inserted");
            self.explicit.remove(&id);
            self.graph.retract(id, &self.explicit);
            if !claim.tombstone() {
                self.graph
                    .admit_one(&claim, &self.profile, &mut self.explicit);
            }
        }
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

    /// Persist the cursor and the claim join as one file.
    ///
    /// The file is written to a temporary path, flushed, and renamed. A crash
    /// keeps the previous file. An older two-file cursor plus `.lattice` is
    /// still read. The lattice is a join, so a cursor that sits ahead of its
    /// lattice is rewound before subscribe.
    pub fn save_cursor(&self, path: &Path) -> std::io::Result<()> {
        let cursor = encode_cursor(&self.cursor);
        let lattice = encode_lattice(self.by_id.values());
        let mut bytes = Vec::with_capacity(8 + cursor.len() + lattice.len());
        bytes.extend_from_slice(SAVED);
        bytes.extend_from_slice(&(cursor.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&cursor);
        bytes.extend_from_slice(&(lattice.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&lattice);
        atomic_write(path, &bytes)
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
        let mut start = Vec::new();
        std::fs::File::open(path)
            .and_then(|file| file.take(4).read_to_end(&mut start))
            .map_err(ReaderError::Io)?;
        if start != SAVED && db.inner().claim_order().has_imports() {
            // Saved by a reader that settled ties in another way (D-R20).
            return Self::bootstrap(db, profile, cut);
        }
        let (cursor, saved) = match load_saved(path) {
            Ok(loaded) => loaded,
            Err(ReaderError::BadEncoding(_)) => return Self::bootstrap(db, profile, cut),
            Err(err) => return Err(err),
        };
        match db.subscribe(&cursor) {
            Ok(mut stream) => {
                let mut view = Self::from_claims_in(profile, saved, db.inner().claim_order());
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

pub(crate) fn atomic_write(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let tmp = path.with_extension("tmp");
    {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    replace_file(&tmp, path)?;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Ok(dir) = std::fs::File::open(parent) {
                let _ = dir.sync_all();
            }
        }
    }
    Ok(())
}

fn replace_file(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        let to_wide = |path: &Path| -> Vec<u16> {
            path.as_os_str()
                .encode_wide()
                .chain(std::iter::once(0))
                .collect()
        };
        let from_w = to_wide(from);
        let to_w = to_wide(to);
        // MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH
        let ok = unsafe { MoveFileExW(from_w.as_ptr(), to_w.as_ptr(), 0x1 | 0x8) };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(windows))]
    {
        std::fs::rename(from, to)
    }
}

#[cfg(windows)]
unsafe extern "system" {
    fn MoveFileExW(existing: *const u16, new: *const u16, flags: u32) -> i32;
}

pub(crate) fn encode_cursor(cursor: &VersionVector) -> Vec<u8> {
    cursor.encode()
}

pub(crate) fn encode_lattice<'a>(claims: impl Iterator<Item = &'a Claim>) -> Vec<u8> {
    let claims: Vec<&Claim> = claims.collect();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(claims.len() as u32).to_le_bytes());
    for claim in claims {
        let encoded = claim_codec::encode_claim(claim);
        bytes.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&encoded);
    }
    bytes
}

pub(crate) fn load_saved(path: &Path) -> Result<(VersionVector, Vec<Claim>), ReaderError> {
    let bytes = std::fs::read(path).map_err(ReaderError::Io)?;
    for magic in [SAVED, SAVED_BEFORE] {
        if bytes.starts_with(magic) {
            return decode_combined_magic(&bytes, magic);
        }
    }
    let loaded = FeedConsumer::load_cursor(path).map_err(ReaderError::Io)?;
    let saved = read_lattice(path)?;
    Ok((rewind_cursor(loaded.cursor(), &saved), saved))
}

pub(crate) fn decode_combined_magic(
    bytes: &[u8],
    magic: &[u8; 4],
) -> Result<(VersionVector, Vec<Claim>), ReaderError> {
    if bytes.len() < 12 || &bytes[..4] != magic {
        return Err(ReaderError::BadEncoding("truncated cursor".into()));
    }
    let cursor_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let cursor_at = 8;
    if cursor_at + cursor_len + 4 > bytes.len() {
        return Err(ReaderError::BadEncoding("truncated cursor".into()));
    }
    let cursor = decode_cursor(&bytes[cursor_at..cursor_at + cursor_len])?;
    let lattice_at = cursor_at + cursor_len;
    let lattice_len =
        u32::from_le_bytes(bytes[lattice_at..lattice_at + 4].try_into().unwrap()) as usize;
    let body = lattice_at + 4;
    if body + lattice_len != bytes.len() {
        return Err(ReaderError::BadEncoding("truncated cursor".into()));
    }
    let claims = decode_lattice(&bytes[body..body + lattice_len])?;
    Ok((cursor, claims))
}

fn decode_cursor(bytes: &[u8]) -> Result<VersionVector, ReaderError> {
    let mut at = 0;
    let cursor = VersionVector::decode_from(bytes, &mut at)
        .map_err(|_| ReaderError::BadEncoding("truncated cursor".into()))?;
    if at != bytes.len() {
        return Err(ReaderError::BadEncoding("truncated cursor".into()));
    }
    Ok(cursor)
}

/// A cursor ahead of the lattice would skip claims the lattice never stored.
fn rewind_cursor(cursor: &VersionVector, claims: &[Claim]) -> VersionVector {
    let mut high: BTreeMap<SessionId, RevisionId> = BTreeMap::new();
    for claim in claims {
        high.entry(claim.session())
            .and_modify(|revision| {
                if claim.revision() > *revision {
                    *revision = claim.revision();
                }
            })
            .or_insert(claim.revision());
    }
    // A folded session is spelled out against the lattice first, so one the
    // lattice never stored is pulled again rather than skipped.
    let named = cursor.materialize(high.iter().map(|(session, revision)| (*session, *revision)));
    let mut out = named.clone();
    for (session, revision) in named.iter() {
        let have = high.get(session).copied().unwrap_or(RevisionId::ZERO);
        if *revision > have {
            if have == RevisionId::ZERO {
                out.remove(*session);
            } else {
                out.insert(*session, have);
            }
        }
    }
    out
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
    decode_lattice(&bytes)
}

fn decode_lattice(bytes: &[u8]) -> Result<Vec<Claim>, ReaderError> {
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
