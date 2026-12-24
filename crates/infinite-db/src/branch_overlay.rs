//! Branches: a cut of main and an overlay of claims on top of it. Writes on
//! a branch stay out of main until a merge admits them.
//!
//! A [`BranchView`] is the fork's cut with the overlay as it was when the
//! view was taken. `ReadView::Branch` accepts one wherever a sealed cut is
//! accepted, so code that reads a cut reads a branch unchanged (D-050-71).
//!
//! `branches/{id}.ovl` is a log. Each commit appends one checksummed frame
//! and syncs it, so a commit costs what it writes and is kept whole or not
//! at all. Overlays from before 0.7.0 are read, and rewritten as a log by
//! the first append.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use imbl::{OrdMap, OrdSet};
use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::branch::{Branch, BranchError, BranchId, BranchRegistry};
use crate::claim::{Claim, RevisionUse};
use crate::claim_codec::{decode_claim, encode_claim};
use crate::engine_error::EngineError;
use crate::hlc::{HlcStamp, SessionId};
use crate::hlc_clock::HlcClock;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::index::chart::ChartIndex;
use crate::intent::IntentOperationKind;
use crate::kind::{Kind, Polarity, SystemKindNames};
use crate::lock_audit::unwrap_lock;
use crate::merge::{
    IdSides, MergeConflict, MergeResult, MergeStrategy, merge_ids_named, says_same,
};
use crate::sealed_cut::{ReadView, SealedCut};
use crate::write::Database;

const REGISTRY_MAGIC: &[u8; 8] = b"IDB_BRN1";
/// No overlay from before 0.7.0 starts with this: it would be the length of
/// a claim of more than a gigabyte.
const OVERLAY_MAGIC: &[u8; 8] = b"IDB_OVL2";
/// Frame header: payload length, then the first bytes of its blake3.
const SUM_BYTES: usize = 16;
const HEADER_BYTES: usize = 4 + SUM_BYTES;
const FRAME_CLAIMS: u8 = 0;
/// Which main revision each merged branch revision became.
const FRAME_MERGED: u8 = 1;

pub struct BranchStore {
    root: PathBuf,
    inner: Mutex<State>,
}

struct State {
    registry: BranchRegistry,
    overlays: BTreeMap<BranchId, Stored>,
}

/// A branch's overlay and where its log ends.
#[derive(Default)]
struct Stored {
    overlay: Overlay,
    /// The fork's cut, once something asked for it.
    base: Option<Arc<SealedCut>>,
    /// Bytes of whole frames. An append starts here, over whatever a crash
    /// or a failed write left behind. Zero: the log is not written yet.
    end: u64,
}

/// What a branch wrote. Clones share structure.
#[derive(Debug, Clone, Default)]
struct Overlay {
    /// Every revision, oldest first.
    claims: OrdMap<NodeId, Vec<Claim>>,
    /// Node to the claims with a revision that names it.
    named: OrdMap<NodeId, OrdSet<NodeId>>,
    /// Branch revision to the main revision a merge wrote it as.
    merged: OrdMap<RevisionId, RevisionId>,
    highest: Option<HlcStamp>,
}

impl Overlay {
    fn admit(&mut self, claim: Claim) {
        for endpoint in claim.endpoints() {
            self.named
                .entry(endpoint.node())
                .or_default()
                .insert(claim.id());
        }
        self.highest = self.highest.max(Some(claim.revision().stamp()));
        let rows = self.claims.entry(claim.id()).or_default();
        let at = rows.partition_point(|row| row.revision() <= claim.revision());
        rows.insert(at, claim);
    }

    fn rows(&self, id: NodeId) -> &[Claim] {
        self.claims.get(&id).map_or(&[], Vec::as_slice)
    }

    fn latest(&self) -> impl Iterator<Item = &Claim> {
        self.claims.values().filter_map(|rows| rows.last())
    }

    /// The latest claim of each id, pointing at the main revisions earlier
    /// merges gave the branch's own.
    fn sources(&self) -> BTreeMap<NodeId, Claim> {
        self.latest()
            .map(|claim| {
                (
                    claim.id(),
                    repoint(claim.clone(), |r| self.merged.get(&r).copied()),
                )
            })
            .collect()
    }

    fn wrote(&self, node: NodeId, revision: RevisionId) -> bool {
        !revision.is_global_legacy()
            && self
                .rows(node)
                .iter()
                .any(|claim| claim.revision() == revision)
    }
}

/// `claim` with every revision it points at, its own aside, looked up in `to`.
fn repoint(claim: Claim, to: impl Fn(RevisionId) -> Option<RevisionId>) -> Claim {
    let mapped = claim.map_revisions_by_use(|used, revision| {
        Ok::<_, std::convert::Infallible>(match used {
            RevisionUse::Own => revision,
            _ => to(revision).unwrap_or(revision),
        })
    });
    match mapped {
        Ok(claim) => claim,
        Err(never) => match never {},
    }
}

/// A branch as it was when the view was taken: the fork's cut, with what
/// the branch wrote on top. An id the branch wrote reads as the branch left
/// it, whatever main says; any other reads as main had it at the fork.
#[derive(Debug, Clone)]
pub struct BranchView {
    branch: BranchId,
    base: Arc<SealedCut>,
    overlay: Overlay,
}

impl BranchView {
    pub fn branch(&self) -> BranchId {
        self.branch
    }

    /// Main at the fork.
    pub fn base(&self) -> &SealedCut {
        &self.base
    }

    /// Ids the branch wrote, deletes included. Id order.
    pub fn changed(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.overlay.claims.keys().copied()
    }

    /// The branch's own revisions of `id`, oldest first.
    pub fn revisions(&self, id: NodeId) -> &[Claim] {
        self.overlay.rows(id)
    }

    pub fn admits(&self, claim: &Claim) -> bool {
        self.overlay
            .rows(claim.id())
            .iter()
            .any(|row| row.revision() == claim.revision())
            || self.base.admits(claim)
    }

    /// Replace the ids the branch wrote in a list read at the fork's cut
    /// with those of its claims that pass.
    pub(crate) fn over(
        &self,
        mut ids: Vec<NodeId>,
        passes: impl Fn(&Claim) -> bool,
    ) -> Vec<NodeId> {
        ids.retain(|id| !self.overlay.claims.contains_key(id));
        ids.extend(self.live().filter(|claim| passes(claim)).map(Claim::id));
        ids.sort();
        ids
    }

    fn live(&self) -> impl Iterator<Item = &Claim> {
        self.overlay.latest().filter(|claim| !claim.tombstone())
    }

    fn naming(&self, node: NodeId) -> impl Iterator<Item = &Claim> {
        self.overlay
            .named
            .get(&node)
            .into_iter()
            .flat_map(|ids| ids.iter())
            .filter_map(|id| self.overlay.rows(*id).last())
            .filter(|claim| !claim.tombstone())
    }
}

/// A writer on a branch. Its claims are validated as main's are, but they
/// go to the branch's log: not to a shard, the feed or the commit log.
/// Dropping it forgets what it did not commit.
pub struct BranchSession<'a> {
    db: &'a Database,
    branch: BranchId,
    clock: HlcClock,
    pending: Vec<Claim>,
}

impl BranchSession<'_> {
    pub fn branch(&self) -> BranchId {
        self.branch
    }

    /// Validate `claim` and queue it for [`Self::commit`]. The revision is
    /// the branch's own. A merge writes the claim to main under a new one
    /// and moves the branch's pins on it along.
    pub fn assert_claim(&mut self, claim: Claim) -> Result<RevisionId, EngineError> {
        let revision = RevisionId::from_stamp(self.clock.stamp()?);
        // Written here now, whatever import it was copied from.
        let claim = claim.at_revision(revision).with_origin(None);
        let view = self.db.branch_view(self.branch)?;
        self.db.check_claim(&claim, ReadView::Branch(&view))?;
        self.pending.push(claim);
        Ok(revision)
    }

    /// Append everything asserted since the last commit in one frame, and
    /// sync it. On an error nothing is applied and the claims stay queued.
    pub fn commit(&mut self) -> Result<(), EngineError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        self.db.check_capacity()?;
        self.db.note_codec(&self.pending)?;
        self.db.branches.append(self.branch, self.pending.clone())?;
        self.pending.clear();
        Ok(())
    }
}

impl BranchStore {
    fn database(&self) -> &Path {
        self.root.parent().expect("branches/ is in the database")
    }

    pub fn open(root: &Path) -> io::Result<Self> {
        let dir = root.join("branches");
        crate::fsio::create_dir_all(&dir)?;
        let registry = read_registry(root)?;
        let mut overlays = BTreeMap::new();
        for branch in registry.iter() {
            if branch.id != BranchId::MAIN {
                overlays.insert(branch.id, read_overlay(&overlay_path(&dir, branch.id))?);
            }
        }
        Ok(Self {
            root: dir,
            inner: Mutex::new(State { registry, overlays }),
        })
    }

    pub fn fork(
        &self,
        name: impl Into<String>,
        head: u64,
        forked_at: RevisionId,
    ) -> io::Result<BranchId> {
        let mut state = unwrap_lock(&self.inner);
        let mut registry = state.registry.clone();
        let id = registry.next_id();
        registry
            .insert(Branch {
                id,
                name: name.into(),
                head,
                parent: Some(BranchId::MAIN),
                forked_at,
            })
            .map_err(|err| io::Error::other(err.to_string()))?;
        write_registry(self.database(), &registry)?;
        state.registry = registry;
        state.overlays.insert(id, Stored::default());
        Ok(id)
    }

    /// Forget a branch and delete its log. Its id is not used again.
    pub fn remove(&self, branch: BranchId) -> io::Result<()> {
        let mut state = unwrap_lock(&self.inner);
        let mut registry = state.registry.clone();
        registry
            .remove(branch)
            .map_err(|err| io::Error::new(io::ErrorKind::NotFound, err))?;
        write_registry(self.database(), &registry)?;
        state.registry = registry;
        state.overlays.remove(&branch);
        crate::fsio::remove_file(&overlay_path(&self.root, branch))?;
        Ok(())
    }

    pub fn get(&self, id: BranchId) -> Option<Branch> {
        unwrap_lock(&self.inner).registry.get(id).cloned()
    }

    /// Every branch, main first.
    pub fn list(&self) -> Vec<Branch> {
        unwrap_lock(&self.inner).registry.iter().cloned().collect()
    }

    /// Add `claims` as one commit.
    pub fn append(&self, branch: BranchId, claims: Vec<Claim>) -> io::Result<()> {
        let frame = claims_frame(&claims);
        self.append_frame(branch, &frame, |overlay| {
            for claim in claims {
                overlay.admit(claim);
            }
        })
    }

    fn note_merged(
        &self,
        branch: BranchId,
        merged: &BTreeMap<RevisionId, RevisionId>,
    ) -> io::Result<()> {
        let mut payload = vec![FRAME_MERGED];
        for (from, to) in merged {
            payload.extend_from_slice(&from.stamp().pack().to_le_bytes());
            payload.extend_from_slice(&to.stamp().pack().to_le_bytes());
        }
        self.append_frame(branch, &framed(&payload), |overlay| {
            overlay.merged.extend(merged.iter().map(|(a, b)| (*a, *b)));
        })
    }

    /// Write and sync one frame, then `apply` it to the overlay. The lock
    /// is held throughout, so frames land in the order they apply.
    fn append_frame(
        &self,
        branch: BranchId,
        frame: &[u8],
        apply: impl FnOnce(&mut Overlay),
    ) -> io::Result<()> {
        let mut state = unwrap_lock(&self.inner);
        let Some(stored) = state.overlays.get_mut(&branch) else {
            let err = BranchError::NotFound(branch);
            return Err(io::Error::new(io::ErrorKind::NotFound, err));
        };
        let path = overlay_path(&self.root, branch);
        if stored.end == 0 {
            // A new log, or an overlay in the old format to carry over.
            let mut bytes = OVERLAY_MAGIC.to_vec();
            let old: Vec<Claim> = stored.overlay.claims.values().flatten().cloned().collect();
            if !old.is_empty() {
                bytes.extend_from_slice(&claims_frame(&old));
            }
            crate::fsio::write_atomic(&path, &bytes)?;
            stored.end = bytes.len() as u64;
        }
        let mut file = File::options().write(true).open(&path)?;
        file.set_len(stored.end)?;
        file.seek(SeekFrom::Start(stored.end))?;
        file.write_all(frame)?;
        file.sync_all()?;
        stored.end += frame.len() as u64;
        apply(&mut stored.overlay);
        Ok(())
    }

    fn overlay(&self, branch: BranchId) -> Option<Overlay> {
        let state = unwrap_lock(&self.inner);
        Some(state.overlays.get(&branch)?.overlay.clone())
    }

    pub fn latest(&self, branch: BranchId) -> BTreeMap<NodeId, Claim> {
        self.overlay(branch)
            .iter()
            .flat_map(Overlay::latest)
            .map(|claim| (claim.id(), claim.clone()))
            .collect()
    }

    pub fn merge_sources(
        &self,
        branch: BranchId,
        base: &BTreeMap<NodeId, Claim>,
        target: &BTreeMap<NodeId, Claim>,
        strategy: MergeStrategy,
    ) -> Result<MergeResult, BranchError> {
        let names = SystemKindNames::default();
        self.merge_sources_named(branch, base, target, strategy, names)
    }

    /// [`Self::merge_sources`] in a database whose system kinds are
    /// spelled `names` (D-050-61).
    pub fn merge_sources_named(
        &self,
        branch: BranchId,
        base: &BTreeMap<NodeId, Claim>,
        target: &BTreeMap<NodeId, Claim>,
        strategy: MergeStrategy,
        names: SystemKindNames,
    ) -> Result<MergeResult, BranchError> {
        let overlay = self.overlay(branch).ok_or(BranchError::NotFound(branch))?;
        let rows = merge_rows(overlay.sources(), base, target);
        Ok(merge_ids_named(rows, strategy, names))
    }
}

/// Only what the branch wrote: an id it never touched is not one it deleted
/// (D-050-66).
fn merge_rows(
    sources: BTreeMap<NodeId, Claim>,
    base: &BTreeMap<NodeId, Claim>,
    target: &BTreeMap<NodeId, Claim>,
) -> Vec<IdSides> {
    sources
        .into_iter()
        .map(|(id, source)| IdSides {
            id,
            base: base.get(&id).cloned(),
            target: target.get(&id).cloned(),
            source: Some(source),
        })
        .collect()
}

fn overlay_path(root: &Path, id: BranchId) -> PathBuf {
    root.join(format!("{}.ovl", id.0))
}

fn registry_path(database: &Path) -> PathBuf {
    database.join("branches").join("registry.bin")
}

fn read_registry(database: &Path) -> io::Result<BranchRegistry> {
    let path = registry_path(database);
    if !path.exists() {
        let mut registry = BranchRegistry::new();
        registry
            .insert(Branch {
                id: BranchId::MAIN,
                name: "main".into(),
                head: 0,
                parent: None,
                forked_at: RevisionId::ZERO,
            })
            .expect("empty registry accepts main");
        write_registry(database, &registry)?;
        return Ok(registry);
    }
    let bytes = crate::format::read_state(database, &path)?;
    if bytes.len() < 12 || &bytes[..8] != REGISTRY_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad branch registry",
        ));
    }
    let count = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let mut at = 12;
    let mut registry = BranchRegistry::new();
    for _ in 0..count {
        let id = read_u64(&bytes, &mut at)?;
        let name = read_str(&bytes, &mut at)?;
        let head = read_u64(&bytes, &mut at)?;
        let parent_flag = *bytes.get(at).ok_or_else(truncated)?;
        at += 1;
        let parent = if parent_flag == 0 {
            None
        } else {
            let parent = read_u64(&bytes, &mut at)?;
            Some(BranchId(parent))
        };
        let packed = read_u128(&bytes, &mut at)?;
        registry
            .insert(Branch {
                id: BranchId(id),
                name,
                head,
                parent,
                forked_at: RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(packed)),
            })
            .map_err(|err| io::Error::other(err.to_string()))?;
    }
    // Written since 0.7.0, so that a dropped branch's id stays unused.
    if at < bytes.len() {
        registry.raise_next_id(read_u64(&bytes, &mut at)?);
    }
    Ok(registry)
}

fn write_registry(database: &Path, registry: &BranchRegistry) -> io::Result<()> {
    let mut bytes = REGISTRY_MAGIC.to_vec();
    let branches: Vec<_> = registry.iter().collect();
    bytes.extend_from_slice(&(branches.len() as u32).to_le_bytes());
    for branch in branches {
        bytes.extend_from_slice(&branch.id.0.to_le_bytes());
        bytes.extend_from_slice(&(branch.name.len() as u32).to_le_bytes());
        bytes.extend_from_slice(branch.name.as_bytes());
        bytes.extend_from_slice(&branch.head.to_le_bytes());
        match branch.parent {
            None => bytes.push(0),
            Some(parent) => {
                bytes.push(1);
                bytes.extend_from_slice(&parent.0.to_le_bytes());
            }
        }
        bytes.extend_from_slice(&branch.forked_at.stamp().pack().to_le_bytes());
    }
    bytes.extend_from_slice(&registry.next_id().0.to_le_bytes());
    crate::format::write_state(database, &registry_path(database), &bytes)
}

fn read_overlay(path: &Path) -> io::Result<Stored> {
    let mut stored = Stored::default();
    if !path.exists() {
        return Ok(stored);
    }
    let bytes = std::fs::read(path)?;
    if !bytes.starts_with(OVERLAY_MAGIC) {
        // Before 0.7.0: bare claims, rewritten whole at each append.
        read_claims(&bytes, &mut stored.overlay)?;
        return Ok(stored);
    }
    let mut at = OVERLAY_MAGIC.len();
    while let Some(header) = bytes.get(at..at + HEADER_BYTES) {
        let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let start = at + HEADER_BYTES;
        // A frame past the end of the file is a commit that never returned.
        let Some(payload) = bytes.get(start..start + len) else {
            break;
        };
        if blake3::hash(payload).as_bytes()[..SUM_BYTES] != header[4..] {
            if start + len == bytes.len() {
                break;
            }
            return Err(corrupt("a damaged frame inside a branch log"));
        }
        match payload.split_first() {
            Some((&FRAME_CLAIMS, claims)) => read_claims(claims, &mut stored.overlay)?,
            Some((&FRAME_MERGED, mut pairs)) => {
                while !pairs.is_empty() {
                    let mut at = 0;
                    let from = read_u128(pairs, &mut at)?;
                    let to = read_u128(pairs, &mut at)?;
                    let revision = |raw| RevisionId::from_stamp(HlcStamp::unpack(raw));
                    stored.overlay.merged.insert(revision(from), revision(to));
                    pairs = &pairs[at..];
                }
            }
            _ => return Err(corrupt("an unknown frame in a branch log")),
        }
        at = start + len;
    }
    stored.end = at as u64;
    Ok(stored)
}

fn read_claims(bytes: &[u8], overlay: &mut Overlay) -> io::Result<()> {
    let mut at = 0;
    while at < bytes.len() {
        let len = bytes.get(at..at + 4).ok_or_else(truncated)?;
        let len = u32::from_le_bytes(len.try_into().unwrap()) as usize;
        at += 4;
        let slice = bytes.get(at..at + len).ok_or_else(truncated)?;
        at += len;
        overlay.admit(decode_claim(slice).map_err(|err| io::Error::other(err.to_string()))?);
    }
    Ok(())
}

fn claims_frame(claims: &[Claim]) -> Vec<u8> {
    let mut payload = vec![FRAME_CLAIMS];
    for claim in claims {
        let bytes = encode_claim(claim);
        payload.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        payload.extend_from_slice(&bytes);
    }
    framed(&payload)
}

fn framed(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_BYTES + payload.len());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&blake3::hash(payload).as_bytes()[..SUM_BYTES]);
    out.extend_from_slice(payload);
    out
}

fn corrupt(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

fn read_u64(bytes: &[u8], at: &mut usize) -> io::Result<u64> {
    let slice = bytes.get(*at..*at + 8).ok_or_else(truncated)?;
    *at += 8;
    Ok(u64::from_le_bytes(slice.try_into().unwrap()))
}

fn read_u128(bytes: &[u8], at: &mut usize) -> io::Result<u128> {
    let slice = bytes.get(*at..*at + 16).ok_or_else(truncated)?;
    *at += 16;
    Ok(u128::from_le_bytes(slice.try_into().unwrap()))
}

fn read_str(bytes: &[u8], at: &mut usize) -> io::Result<String> {
    if bytes.len() < *at + 4 {
        return Err(truncated());
    }
    let len = u32::from_le_bytes(bytes[*at..*at + 4].try_into().unwrap()) as usize;
    *at += 4;
    let slice = bytes.get(*at..*at + len).ok_or_else(truncated)?;
    *at += len;
    std::str::from_utf8(slice)
        .map(str::to_string)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

fn truncated() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "truncated branch file")
}

impl Database {
    /// Fork main as it is now. The branch keeps reading that cut of main,
    /// whatever main does later.
    pub fn fork_branch(
        &self,
        name: &str,
        scopes: BTreeSet<SpaceId>,
    ) -> Result<BranchId, EngineError> {
        let snapshot = self.capture_snapshot(scopes)?;
        Ok(self
            .branches
            .fork(name, snapshot.id, snapshot.vector.fetch_ceiling())?)
    }

    /// Every branch, main first.
    pub fn branches(&self) -> Vec<Branch> {
        self.branches.list()
    }

    /// Forget `branch` and everything written on it. Main is not touched:
    /// what was merged stays. Views already taken keep reading.
    pub fn drop_branch(&self, branch: BranchId) -> Result<(), EngineError> {
        self.forked(branch)?;
        Ok(self.branches.remove(branch)?)
    }

    fn forked(&self, id: BranchId) -> Result<Branch, EngineError> {
        self.branches
            .get(id)
            .filter(|branch| branch.id != BranchId::MAIN)
            .ok_or(EngineError::BranchNotFound(id))
    }

    /// `branch` as it is now, for `ReadView::Branch`.
    pub fn branch_view(&self, branch: BranchId) -> Result<BranchView, EngineError> {
        let info = self.forked(branch)?;
        let view = |stored: &Stored| {
            Some(BranchView {
                branch,
                base: Arc::clone(stored.base.as_ref()?),
                overlay: stored.overlay.clone(),
            })
        };
        let missing = || EngineError::BranchNotFound(branch);
        {
            let state = unwrap_lock(&self.branches.inner);
            if let Some(view) = view(state.overlays.get(&branch).ok_or_else(missing)?) {
                return Ok(view);
            }
        }
        // Read the snapshot file once, and not under the lock.
        let vector = match info.head {
            0 => Default::default(),
            head => self.open_snapshot(head)?.vector,
        };
        let mut state = unwrap_lock(&self.branches.inner);
        let stored = state.overlays.get_mut(&branch).ok_or_else(missing)?;
        stored.base = Some(Arc::new(SealedCut::from_vector(vector)));
        view(stored).ok_or_else(missing)
    }

    /// Open a writer on `branch`.
    pub fn open_branch_session(&self, branch: BranchId) -> Result<BranchSession<'_>, EngineError> {
        let info = self.forked(branch)?;
        // A session id of its own, so a branch revision is no one else's.
        // It never commits to main, so it need not stay open there.
        let session: SessionId = self.watermarks.mint_session_id()?;
        self.watermarks.fold(session);
        let mut clock = HlcClock::above(session, self.watermarks.stamp_floor().clone());
        clock.receive(info.forked_at.stamp());
        if let Some(highest) = self.branches.overlay(branch).and_then(|o| o.highest) {
            clock.receive(highest);
        }
        Ok(BranchSession {
            db: self,
            branch,
            clock,
            pending: Vec::new(),
        })
    }

    /// Write `claims` on `branch` as one commit of a session of its own.
    pub fn append_branch(&self, branch: BranchId, claims: Vec<Claim>) -> Result<(), EngineError> {
        let mut session = self.open_branch_session(branch)?;
        for claim in claims {
            session.assert_claim(claim)?;
        }
        session.commit()
    }

    /// Bring what `branch` wrote back into main.
    ///
    /// Only ids the branch wrote are looked at, and only claims that change
    /// main are written and returned in `applied`. A delete on one side and
    /// a change on the other is a conflict. Merging again writes nothing.
    ///
    /// Merged claims get revisions of main, and an endpoint pinned to a
    /// branch revision is pinned to the one it became. Where it became none
    /// (superseded on the branch, or itself in conflict), the claim with
    /// the pin is a conflict too, under every strategy: main has nothing
    /// for it to point at.
    pub fn merge_branch(
        &self,
        branch: BranchId,
        strategy: MergeStrategy,
    ) -> Result<MergeResult, EngineError> {
        let view = self.branch_view(branch)?;
        let overlay = &view.overlay;
        let names = self.system_kind_names();
        // Each id's state at the fork and now, deletes included. An id main
        // buried must reach the merge as buried, not as its last live
        // revision.
        let mut base = BTreeMap::new();
        let mut target = BTreeMap::new();
        for id in view.changed() {
            if let Some(claim) = self.latest_admitted(id, ReadView::Sealed(&view.base)) {
                base.insert(id, claim);
            }
            if let Some(claim) = self.latest_admitted(id, ReadView::Live) {
                target.insert(id, claim);
            }
        }
        let sources = overlay.sources();
        let rows = merge_rows(sources.clone(), &base, &target);
        let mut result = merge_ids_named(rows, strategy, names);

        // Branch revisions whose claim main already holds as it is.
        let mut becomes: BTreeMap<RevisionId, RevisionId> = sources
            .values()
            .filter(|source| !source.revision().is_global_legacy())
            .filter_map(|source| {
                let there = target.get(&source.id())?;
                says_same(source, there, names).then(|| (source.revision(), there.revision()))
            })
            .collect();
        hold_dangling(&mut result, overlay, &becomes, &base, &target);
        if result.applied.is_empty() {
            return Ok(result);
        }

        // Commit the merge through a real session (M7): each claim gets a
        // stamp the session's watermark allocated, is validated, goes
        // through the WAL, and reaches the feed and sealed cuts like any
        // other commit. A made-up stamp in another writer's session could
        // collide with one that writer mints later, or sit behind cursors.
        // The stamps come first, because claims can pin each other.
        let session = self.open_session()?;
        let mut stamps = Vec::with_capacity(result.applied.len());
        for claim in &result.applied {
            let revision = session.stamp()?;
            stamps.push(revision);
            let own = sources[&claim.id()].revision();
            if !own.is_global_legacy() {
                becomes.insert(own, revision);
            }
        }
        let claims = std::mem::take(&mut result.applied);
        for (at, claim) in claims.into_iter().enumerate() {
            // Written here now, whatever import the branch copied it from.
            let claim = repoint(claim, |revision| becomes.get(&revision).copied())
                .with_origin(None)
                .at_revision(stamps[at]);
            if let Err(err) =
                self.append_stamped(&session, claim.clone(), IntentOperationKind::Insert)
            {
                for revision in &stamps[at + 1..] {
                    session.retire_failed(*revision, "the merge was refused");
                }
                return Err(err);
            }
            result.applied.push(claim);
        }
        self.commit(&session)?;
        // Main has the merge by now. Merging again is safe either way.
        self.branches
            .note_merged(branch, &becomes)
            .map_err(|err| EngineError::CommittedWithError(Box::new(err.into())))?;
        Ok(result)
    }

    /// `InfiniteDb::incident` on a branch.
    pub(crate) fn incident_on(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        kind: Option<&Kind>,
        view: &BranchView,
    ) -> Result<Vec<(NodeId, Polarity)>, EngineError> {
        let mut rows = self.incident_sealed(node, polarity, kind, &view.base)?;
        rows.retain(|(id, _)| !view.overlay.claims.contains_key(id));
        for claim in view.naming(node) {
            let wanted = match kind {
                Some(kind) => claim.kind() == kind,
                None => self.reverse_indexed(claim.kind()),
            };
            if !wanted {
                continue;
            }
            rows.extend(
                claim
                    .endpoints()
                    .iter()
                    .filter(|end| end.node() == node)
                    .filter(|end| polarity.is_none_or(|want| end.polarity() == want))
                    .map(|end| (claim.id(), end.polarity())),
            );
        }
        Ok(rows)
    }

    pub(crate) fn chart_cell_on(
        &self,
        container: NodeId,
        cell: &VectorKey,
        view: &BranchView,
    ) -> Result<Vec<NodeId>, EngineError> {
        let ids = self.chart_cell_sealed(container, cell, &view.base)?;
        let hits = self.chart_of(view).cell_candidates(container, cell);
        Ok(with_hits(view, ids, hits))
    }

    pub(crate) fn chart_box_on(
        &self,
        container: NodeId,
        region: &BoxQuery,
        view: &BranchView,
    ) -> Result<Vec<NodeId>, EngineError> {
        let ids = self.chart_box_sealed(container, region, &view.base)?;
        let hits = self.chart_of(view).box_candidates(container, region);
        Ok(with_hits(view, ids, hits))
    }

    /// The places the branch wrote, charted.
    fn chart_of(&self, view: &BranchView) -> ChartIndex {
        let claims: Vec<Claim> = view.live().cloned().collect();
        ChartIndex::from_claims_named(&claims, self.system_kind_names())
    }
}

fn with_hits(
    view: &BranchView,
    ids: Vec<NodeId>,
    hits: Vec<crate::index::chart::ChartHit>,
) -> Vec<NodeId> {
    let hits: BTreeSet<NodeId> = hits.into_iter().map(|hit| hit.claim).collect();
    view.over(ids, |claim| hits.contains(&claim.id()))
}

/// Turn every applied claim with a pin main will not be able to follow into
/// a conflict. Holding one back can leave another's pin without a target,
/// so this runs until nothing changes.
fn hold_dangling(
    result: &mut MergeResult,
    overlay: &Overlay,
    kept: &BTreeMap<RevisionId, RevisionId>,
    base: &BTreeMap<NodeId, Claim>,
    target: &BTreeMap<NodeId, Claim>,
) {
    let latest = |id: NodeId| overlay.rows(id).last().map(Claim::revision);
    loop {
        let landing: HashMap<NodeId, Option<RevisionId>> = result
            .applied
            .iter()
            .map(|claim| (claim.id(), latest(claim.id())))
            .collect();
        let (fine, dangling): (Vec<_>, Vec<_>) = std::mem::take(&mut result.applied)
            .into_iter()
            .partition(|claim| {
                claim.endpoints().iter().all(|end| {
                    end.pin().is_none_or(|pin| {
                        !overlay.wrote(end.node(), pin)
                            || kept.contains_key(&pin)
                            || landing.get(&end.node()) == Some(&Some(pin))
                    })
                })
            });
        result.applied = fine;
        if dangling.is_empty() {
            return;
        }
        for claim in dangling {
            let id = claim.id();
            result.conflicts.push(MergeConflict {
                id,
                content: true,
                position: false,
                base: base.get(&id).cloned(),
                target: target.get(&id).cloned(),
                source: overlay.rows(id).last().cloned(),
            });
        }
    }
}
