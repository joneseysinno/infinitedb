//! Branches: a cut of main and an overlay of claims on top of it. Writes on
//! a branch stay out of main until a merge admits them.
//!
//! A [`BranchView`] is the fork's cut with the overlay as it was when the
//! view was taken. `ReadView::Branch` accepts one wherever a sealed cut is
//! accepted, so code that reads a cut reads a branch unchanged (D-050-71).
//!
//! `branches/{id}.ovl` is a log. Each commit appends one checksummed frame
//! and syncs it, so a commit costs what it writes and is kept whole or not
//! at all. A last frame that is not whole is left out and reported
//! (D-050-86). Overlays from before 0.7.0 are read, and rewritten as a log by
//! the first append. In an encrypted database a frame is one sealed record.

use crate::sealed::{self, DbRoot, FileCipher, FileKind, Nonces, Root};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::io::{self, Seek, SeekFrom, Write};
use std::path::PathBuf;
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
    root: DbRoot,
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
    /// Set for a sealed log that is written.
    cipher: Option<FileCipher>,
    torn: Option<TornEnd>,
}

/// A log that did not end in a whole frame when it was opened.
struct TornEnd {
    what: String,
    /// The bytes past the whole frames are still only in the log, so it is
    /// copied before anything is written over them.
    uncopied: bool,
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
    pub fn open(root: &(impl Root + ?Sized)) -> io::Result<Self> {
        let dir = root.path().join("branches");
        crate::fsio::create_dir_all(&dir)?;
        let registry = read_registry(root)?;
        let mut overlays = BTreeMap::new();
        for branch in registry.iter() {
            if branch.id != BranchId::MAIN {
                overlays.insert(branch.id, read_overlay(root, branch.id)?);
            }
        }
        Ok(Self {
            root: DbRoot::of(root),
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
        write_registry(&self.root, &registry)?;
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
        write_registry(&self.root, &registry)?;
        state.registry = registry;
        state.overlays.remove(&branch);
        let path = overlay_path(&self.root, branch);
        crate::fsio::remove_file(&path)?;
        let copies = (1..).map(|n| crate::shard_log::damaged_name(&path, n));
        for copy in copies.take_while(|copy| copy.exists()) {
            crate::fsio::remove_file(&copy)?;
        }
        Ok(())
    }

    /// Run `f` while no branch is written, forked or dropped.
    pub(crate) fn hold<T>(&self, f: impl FnOnce() -> T) -> T {
        let _state = unwrap_lock(&self.inner);
        f()
    }

    pub fn get(&self, id: BranchId) -> Option<Branch> {
        unwrap_lock(&self.inner).registry.get(id).cloned()
    }

    /// Every branch, main first.
    pub fn list(&self) -> Vec<Branch> {
        unwrap_lock(&self.inner).registry.iter().cloned().collect()
    }

    fn torn(&self) -> BTreeMap<BranchId, String> {
        unwrap_lock(&self.inner)
            .overlays
            .iter()
            .filter_map(|(id, stored)| Some((*id, stored.torn.as_ref()?.what.clone())))
            .collect()
    }

    /// Add `claims` as one commit.
    pub fn append(&self, branch: BranchId, claims: Vec<Claim>) -> io::Result<()> {
        self.append_frame(branch, &claims_payload(&claims), |overlay| {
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
        self.append_frame(branch, &payload, |overlay| {
            overlay.merged.extend(merged.iter().map(|(a, b)| (*a, *b)));
        })
    }

    /// Write and sync one frame, then `apply` it to the overlay. The lock
    /// is held throughout, so frames land in the order they apply.
    fn append_frame(
        &self,
        branch: BranchId,
        payload: &[u8],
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
            let (mut bytes, cipher) = match sealed::start(&self.root, &path, FileKind::BranchLog)? {
                Some((header, cipher)) => (header.to_vec(), Some(cipher)),
                None => (OVERLAY_MAGIC.to_vec(), None),
            };
            let old: Vec<Claim> = stored.overlay.claims.values().flatten().cloned().collect();
            if !old.is_empty() {
                let at = bytes.len() as u64;
                put_frame(&claims_payload(&old), cipher.as_ref(), at, &mut bytes)?;
            }
            crate::fsio::write_atomic(&path, &bytes)?;
            stored.cipher = cipher;
            stored.end = bytes.len() as u64;
        }
        if let Some(torn) = stored.torn.as_mut().filter(|torn| torn.uncopied) {
            crate::shard_log::keep_copy(&path)?;
            torn.uncopied = false;
        }
        let mut frame = Vec::new();
        put_frame(payload, stored.cipher.as_ref(), stored.end, &mut frame)?;
        let mut file = File::options().write(true).open(&path)?;
        file.set_len(stored.end)?;
        file.seek(SeekFrom::Start(stored.end))?;
        file.write_all(&frame)?;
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

fn overlay_path(root: &(impl Root + ?Sized), id: BranchId) -> PathBuf {
    root.path().join("branches").join(format!("{}.ovl", id.0))
}

fn registry_path(database: &(impl Root + ?Sized)) -> PathBuf {
    database.path().join("branches").join("registry.bin")
}

fn read_registry(database: &(impl Root + ?Sized)) -> io::Result<BranchRegistry> {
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

fn write_registry(database: &(impl Root + ?Sized), registry: &BranchRegistry) -> io::Result<()> {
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

fn read_overlay(root: &(impl Root + ?Sized), id: BranchId) -> io::Result<Stored> {
    let path = &overlay_path(root, id);
    let mut stored = Stored::default();
    if !path.exists() {
        return Ok(stored);
    }
    let bytes = std::fs::read(path)?;
    stored.cipher = sealed::cipher(root, path, FileKind::BranchLog, &bytes)?;
    let cipher = stored.cipher.clone();
    let cipher = cipher.as_ref();
    if cipher.is_none() && !bytes.starts_with(OVERLAY_MAGIC) {
        // Before 0.7.0: bare claims, rewritten whole at each append.
        read_claims(&bytes, &mut stored.overlay)?;
        return Ok(stored);
    }
    let mut at = match cipher {
        Some(_) => sealed::HEADER,
        None => OVERLAY_MAGIC.len(),
    };
    while at < bytes.len() {
        let (payload, len) = match take_frame(&bytes, at, cipher) {
            Ok(frame) => frame,
            // Commits are synced in order, so a commit that never returned
            // is the last thing in the file. The damage can be in the
            // length, so what follows is searched for.
            Err(why) if (at + 1..bytes.len()).any(|next| is_commit(&bytes, next, cipher)) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{} is damaged: the commit at byte {at} {why}, and whole commits follow it",
                        path.display()
                    ),
                ));
            }
            Err(why) => {
                stored.torn = Some(TornEnd {
                    what: format!("the last commit, at byte {at}, {why}"),
                    uncopied: true,
                });
                break;
            }
        };
        apply_frame(&payload, &mut stored.overlay)?;
        at += len;
    }
    stored.end = at as u64;
    Ok(stored)
}

/// Write the log of branch `id` of `old` into `new`, frame by frame.
/// Returns why the end was left out, if it cannot be read.
pub(crate) fn copy_log(
    old: &impl Root,
    new: &impl Root,
    id: BranchId,
) -> io::Result<Option<String>> {
    let stored = read_overlay(old, id)?;
    let bytes = std::fs::read(overlay_path(old, id))?;
    let path = overlay_path(new, id);
    let (mut out, cipher) = match sealed::start(new, &path, FileKind::BranchLog)? {
        Some((header, cipher)) => (header.to_vec(), Some(cipher)),
        None => (OVERLAY_MAGIC.to_vec(), None),
    };
    let mut put = |payload: &[u8]| {
        let at = out.len() as u64;
        put_frame(payload, cipher.as_ref(), at, &mut out)
    };
    if stored.cipher.is_none() && !bytes.starts_with(OVERLAY_MAGIC) {
        if !bytes.is_empty() {
            put(&[&[FRAME_CLAIMS], bytes.as_slice()].concat())?;
        }
    } else {
        let mut at = match stored.cipher {
            Some(_) => sealed::HEADER,
            None => OVERLAY_MAGIC.len(),
        };
        while (at as u64) < stored.end {
            let (payload, len) = take_frame(&bytes, at, stored.cipher.as_ref()).map_err(corrupt)?;
            put(&payload)?;
            at += len;
        }
    }
    crate::fsio::write_atomic(&path, &out)?;
    Ok(stored.torn.map(|torn| torn.what))
}

/// What [`Database::repair_branch_logs`] did to one log.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BranchRepair {
    pub branch: BranchId,
    /// Commits and merges that were readable and are kept.
    pub kept: usize,
    /// Byte ranges of the damaged log that held no readable commit.
    pub lost: Vec<std::ops::Range<u64>>,
    /// The log as it was found.
    pub damaged_copy: PathBuf,
}

/// Write again, from what can be read of them, the branch logs of the closed
/// database at `root` that would refuse its open.
pub(crate) fn repair(root: &(impl Root + ?Sized)) -> io::Result<Vec<BranchRepair>> {
    let mut repairs = Vec::new();
    if !registry_path(root).exists() {
        return Ok(repairs);
    }
    for branch in read_registry(root)?.iter() {
        match read_overlay(root, branch.id) {
            Ok(_) => continue,
            Err(err) if err.kind() == io::ErrorKind::InvalidData => {}
            Err(err) => return Err(err),
        }
        let path = overlay_path(root, branch.id);
        let bytes = std::fs::read(&path)?;
        let (payloads, lost) = match sealed::cipher(root, &path, FileKind::BranchLog, &bytes) {
            Ok(cipher) => salvage(&bytes, cipher.as_ref()),
            // Its key is made from the header, so nothing can be read.
            Err(_) => (Vec::new(), std::iter::once(0..bytes.len() as u64).collect()),
        };
        let damaged_copy = crate::shard_log::keep_copy(&path)?;
        let (mut out, cipher) = match sealed::start(root, &path, FileKind::BranchLog)? {
            Some((header, cipher)) => (header.to_vec(), Some(cipher)),
            None => (OVERLAY_MAGIC.to_vec(), None),
        };
        for payload in &payloads {
            let at = out.len() as u64;
            put_frame(payload, cipher.as_ref(), at, &mut out)?;
        }
        crate::fsio::write_atomic(&path, &out)?;
        repairs.push(BranchRepair {
            branch: branch.id,
            kept: payloads.len(),
            lost,
            damaged_copy,
        });
    }
    Ok(repairs)
}

/// The whole frames of the log `bytes`, and the ranges between them.
fn salvage(bytes: &[u8], cipher: Option<&FileCipher>) -> (Vec<Vec<u8>>, Vec<std::ops::Range<u64>>) {
    let start = match cipher {
        Some(_) => sealed::HEADER,
        None if bytes.starts_with(OVERLAY_MAGIC) => OVERLAY_MAGIC.len(),
        None => 0,
    };
    let (mut payloads, mut lost) = (Vec::new(), Vec::new());
    let (mut at, mut from) = (start, start);
    while at < bytes.len() {
        let whole = is_commit(bytes, at, cipher)
            .then(|| take_frame(bytes, at, cipher).ok())
            .flatten()
            .filter(|(payload, _)| apply_frame(payload, &mut Overlay::default()).is_ok());
        let Some((payload, len)) = whole else {
            at += 1;
            continue;
        };
        if from < at {
            lost.push(from as u64..at as u64);
        }
        payloads.push(payload.into_owned());
        at += len;
        from = at;
    }
    if from < bytes.len() {
        lost.push(from as u64..bytes.len() as u64);
    }
    (payloads, lost)
}

/// Add what one frame of a log says to `overlay`.
fn apply_frame(payload: &[u8], overlay: &mut Overlay) -> io::Result<()> {
    match payload.split_first() {
        Some((&FRAME_CLAIMS, claims)) => read_claims(claims, overlay),
        Some((&FRAME_MERGED, mut pairs)) => {
            while !pairs.is_empty() {
                let mut at = 0;
                let from = read_u128(pairs, &mut at)?;
                let to = read_u128(pairs, &mut at)?;
                let revision = |raw| RevisionId::from_stamp(HlcStamp::unpack(raw));
                overlay.merged.insert(revision(from), revision(to));
                pairs = &pairs[at..];
            }
            Ok(())
        }
        _ => Err(corrupt("an unknown frame in a branch log")),
    }
}

/// Why the log of branch `id` cannot be read to its end, if it cannot.
pub(crate) fn check_log(root: &(impl Root + ?Sized), id: BranchId) -> Option<String> {
    match read_overlay(root, id) {
        Ok(stored) => stored.torn.map(|torn| torn.what),
        Err(err) => Some(err.to_string()),
    }
}

/// The payload of the frame at byte `at` of the log `bytes`, and the
/// frame's length, or why there is none.
fn take_frame<'a>(
    bytes: &'a [u8],
    at: usize,
    cipher: Option<&FileCipher>,
) -> Result<(Cow<'a, [u8]>, usize), &'static str> {
    const SHORT: &str = "ends early";
    let bytes = &bytes[at..];
    if let Some(cipher) = cipher {
        let (payload, len) = cipher.open_record(at as u64, bytes)?;
        return Ok((payload.into(), len));
    }
    let (header, rest) = bytes.split_at_checked(HEADER_BYTES).ok_or(SHORT)?;
    let len = u32::from_le_bytes(header[..4].try_into().expect("4 bytes")) as usize;
    let payload = rest.get(..len).ok_or(SHORT)?;
    if blake3::hash(payload).as_bytes()[..SUM_BYTES] != header[4..] {
        return Err("fails its checksum");
    }
    Ok((payload.into(), HEADER_BYTES + len))
}

/// Whether a whole frame starts at byte `at` of the log. Asked at every byte after a bad
/// frame, so what the payload must look like is checked before its sum.
fn is_commit(log: &[u8], at: usize, cipher: Option<&FileCipher>) -> bool {
    if cipher.is_some() {
        return take_frame(log, at, cipher).is_ok();
    }
    let bytes = &log[at..];
    let Some((header, rest)) = bytes.split_at_checked(HEADER_BYTES) else {
        return false;
    };
    let len = u32::from_le_bytes(header[..4].try_into().expect("4 bytes")) as usize;
    let shaped = match rest.get(..len).and_then(<[u8]>::split_first) {
        Some((&FRAME_CLAIMS, mut claims)) => loop {
            let Some((len, rest)) = claims.split_first_chunk() else {
                break claims.is_empty();
            };
            match rest.split_at_checked(u32::from_le_bytes(*len) as usize) {
                Some((claim, rest)) if !claim.is_empty() => claims = rest,
                _ => break false,
            }
        },
        Some((&FRAME_MERGED, pairs)) => pairs.len() % 32 == 0,
        _ => false,
    };
    shaped && take_frame(log, at, None).is_ok()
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

fn claims_payload(claims: &[Claim]) -> Vec<u8> {
    let mut payload = vec![FRAME_CLAIMS];
    for claim in claims {
        let bytes = encode_claim(claim);
        payload.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        payload.extend_from_slice(&bytes);
    }
    payload
}

/// Append to `out` the frame of `payload` that will stand at byte `at`.
fn put_frame(
    payload: &[u8],
    cipher: Option<&FileCipher>,
    at: u64,
    out: &mut Vec<u8>,
) -> io::Result<()> {
    if let Some(cipher) = cipher {
        return cipher.seal_record(at, payload, out, &mut Nonces::new(1));
    }
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&blake3::hash(payload).as_bytes()[..SUM_BYTES]);
    out.extend_from_slice(payload);
    Ok(())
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

    /// Branches whose log did not end in a whole commit when this database
    /// was opened, with the reason. What is left out was the last commit: one
    /// a crash interrupted before it returned, or one that returned and was
    /// damaged since. The bytes cannot always tell which.
    ///
    /// The log is reported at each open until the branch is written on
    /// again. That first copies it, as found, to
    /// `branches/{id}.ovl.damaged{n}`.
    pub fn torn_branch_logs(&self) -> BTreeMap<BranchId, String> {
        self.branches.torn()
    }

    /// Every revision written on `branch`, by id and oldest first.
    pub(crate) fn branch_claims(&self, branch: BranchId) -> Vec<Claim> {
        let overlay = self.branches.overlay(branch);
        overlay.map_or_else(Vec::new, |overlay| {
            overlay.claims.values().flatten().cloned().collect()
        })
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
            // One time for the whole merge (D-050-100).
            let revision = if stamps.is_empty() {
                session.stamp()?
            } else {
                session.stamp_again()?
            };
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
        ChartIndex::from_claims_in(&claims, self.system_kind_names(), self.claim_order())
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
