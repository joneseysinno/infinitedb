//! Branch overlays keyed by `NodeId`. Writes on a branch stay out of main
//! until a merge admits them.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::branch::{Branch, BranchError, BranchId, BranchRegistry};
use crate::claim::Claim;
use crate::claim_codec::{decode_claim, encode_claim};
use crate::ids::{NodeId, RevisionId};
use crate::lock_audit::unwrap_lock;
use crate::merge::{IdSides, MergeResult, MergeStrategy, merge_ids_named};
use crate::sealed_cut::{ReadView, SealedCut};
use crate::write::Database;

const REGISTRY_MAGIC: &[u8; 8] = b"IDB_BRN1";

pub struct BranchStore {
    root: PathBuf,
    inner: Mutex<State>,
}

struct State {
    registry: BranchRegistry,
    overlays: BTreeMap<BranchId, BTreeMap<NodeId, Vec<Claim>>>,
}

impl BranchStore {
    pub fn open(root: &Path) -> io::Result<Self> {
        let dir = root.join("branches");
        crate::fsio::create_dir_all(&dir)?;
        let registry = read_registry(&dir.join("registry.bin"))?;
        let mut overlays = BTreeMap::new();
        for branch in registry.iter() {
            if branch.id == BranchId::MAIN {
                continue;
            }
            overlays.insert(branch.id, read_overlay(&overlay_path(&dir, branch.id))?);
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
        let branch = Branch {
            id: state.registry.next_id(),
            name: name.into(),
            head,
            parent: Some(BranchId::MAIN),
            forked_at,
        };
        let id = branch.id;
        state
            .registry
            .insert(branch)
            .map_err(|err| io::Error::other(err.to_string()))?;
        state.overlays.insert(id, BTreeMap::new());
        write_registry(&self.root.join("registry.bin"), &state.registry)?;
        Ok(id)
    }

    pub fn get(&self, id: BranchId) -> Option<Branch> {
        unwrap_lock(&self.inner).registry.get(id).cloned()
    }

    pub fn append(&self, branch: BranchId, claims: Vec<Claim>) -> io::Result<()> {
        let mut state = unwrap_lock(&self.inner);
        if state.registry.get(branch).is_none() {
            return Err(io::Error::new(io::ErrorKind::NotFound, "branch not found"));
        }
        let overlay = state.overlays.entry(branch).or_default();
        for claim in claims {
            overlay.entry(claim.id()).or_default().push(claim);
        }
        // Written under the lock: of two appends at once, the file must end
        // up with both.
        write_overlay(&overlay_path(&self.root, branch), overlay)
    }

    pub fn latest(&self, branch: BranchId) -> BTreeMap<NodeId, Claim> {
        let state = unwrap_lock(&self.inner);
        let mut out = BTreeMap::new();
        if let Some(overlay) = state.overlays.get(&branch) {
            for (id, claims) in overlay {
                if let Some(claim) = claims.iter().max_by_key(|claim| claim.revision()) {
                    out.insert(*id, claim.clone());
                }
            }
        }
        out
    }

    pub fn merge_sources(
        &self,
        branch: BranchId,
        base: &BTreeMap<NodeId, Claim>,
        target: &BTreeMap<NodeId, Claim>,
        strategy: MergeStrategy,
    ) -> Result<MergeResult, BranchError> {
        self.merge_sources_named(
            branch,
            base,
            target,
            strategy,
            crate::kind::SystemKindNames::default(),
        )
    }

    /// [`Self::merge_sources`] in a database whose system kinds are
    /// spelled `names` (D-050-61).
    pub fn merge_sources_named(
        &self,
        branch: BranchId,
        base: &BTreeMap<NodeId, Claim>,
        target: &BTreeMap<NodeId, Claim>,
        strategy: MergeStrategy,
        names: crate::kind::SystemKindNames,
    ) -> Result<MergeResult, BranchError> {
        let state = unwrap_lock(&self.inner);
        if state.registry.get(branch).is_none() {
            return Err(BranchError::NotFound(branch));
        }
        let source = self_latest(&state, branch);
        // Only what the branch wrote: an id it never touched is not one it
        // deleted (D-050-66).
        let rows = source
            .into_iter()
            .map(|(id, source)| IdSides {
                id,
                base: base.get(&id).cloned(),
                target: target.get(&id).cloned(),
                source: Some(source),
            })
            .collect();
        Ok(merge_ids_named(rows, strategy, names))
    }
}

fn self_latest(state: &State, branch: BranchId) -> BTreeMap<NodeId, Claim> {
    let mut out = BTreeMap::new();
    if let Some(overlay) = state.overlays.get(&branch) {
        for (id, claims) in overlay {
            if let Some(claim) = claims.iter().max_by_key(|claim| claim.revision()) {
                out.insert(*id, claim.clone());
            }
        }
    }
    out
}

fn overlay_path(root: &Path, id: BranchId) -> PathBuf {
    root.join(format!("{}.ovl", id.0))
}

fn read_registry(path: &Path) -> io::Result<BranchRegistry> {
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
        write_registry(path, &registry)?;
        return Ok(registry);
    }
    let mut file = File::open(path)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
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
    Ok(registry)
}

fn write_registry(path: &Path, registry: &BranchRegistry) -> io::Result<()> {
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
    crate::fsio::write_atomic(path, &bytes)
}

fn read_overlay(path: &Path) -> io::Result<BTreeMap<NodeId, Vec<Claim>>> {
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    let mut file = File::open(path)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let mut at = 0;
    let mut out: BTreeMap<NodeId, Vec<Claim>> = BTreeMap::new();
    while at < bytes.len() {
        if bytes.len() < at + 4 {
            return Err(truncated());
        }
        let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
        at += 4;
        let slice = bytes.get(at..at + len).ok_or_else(truncated)?;
        at += len;
        let claim = decode_claim(slice).map_err(|err| io::Error::other(err.to_string()))?;
        out.entry(claim.id()).or_default().push(claim);
    }
    Ok(out)
}

/// Rewritten whole, so it goes through tmp and rename: an in-place
/// truncate would lose the overlay to a crash mid-write.
fn write_overlay(path: &Path, overlay: &BTreeMap<NodeId, Vec<Claim>>) -> io::Result<()> {
    let mut out = Vec::new();
    for claims in overlay.values() {
        for claim in claims {
            let bytes = encode_claim(claim);
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(&bytes);
        }
    }
    crate::fsio::write_atomic(path, &out)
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
    pub fn fork_branch(
        &self,
        name: &str,
        scopes: std::collections::BTreeSet<crate::ids::SpaceId>,
    ) -> Result<BranchId, crate::engine_error::EngineError> {
        let snapshot = self.capture_snapshot(scopes)?;
        Ok(self
            .branches
            .fork(name, snapshot.id, snapshot.vector.fetch_ceiling())?)
    }

    pub fn append_branch(
        &self,
        branch: BranchId,
        claims: Vec<Claim>,
    ) -> Result<(), crate::engine_error::EngineError> {
        Ok(self.branches.append(branch, claims)?)
    }

    /// Bring what `branch` wrote back into main.
    ///
    /// Only ids the branch wrote are looked at, and only claims that change
    /// main are written and returned in `applied`. A delete on one side and
    /// a change on the other is a conflict. Merging again writes nothing.
    pub fn merge_branch(
        &self,
        branch: BranchId,
        strategy: MergeStrategy,
    ) -> Result<MergeResult, crate::engine_error::EngineError> {
        let info = self
            .branches
            .get(branch)
            .ok_or_else(|| crate::engine_error::EngineError::Intent("branch not found".into()))?;
        // Each id's state at the fork and now, deletes included. An id main
        // buried must reach the merge as buried, not as its last live
        // revision.
        let fork = match info.head {
            0 => None,
            head => Some(SealedCut::from_vector(self.open_snapshot(head)?.vector)),
        };
        let mut base = BTreeMap::new();
        let mut target = BTreeMap::new();
        for id in self.branches.latest(branch).into_keys() {
            if let Some(claim) = fork
                .as_ref()
                .and_then(|cut| self.latest_admitted(id, ReadView::Sealed(cut)))
            {
                base.insert(id, claim);
            }
            if let Some(claim) = self.latest_admitted(id, ReadView::Live) {
                target.insert(id, claim);
            }
        }
        let result = self
            .branches
            .merge_sources_named(branch, &base, &target, strategy, self.system_kind_names())
            .map_err(|err| crate::engine_error::EngineError::Intent(err.to_string()))?;
        // Commit the merge through a real session (M7): each claim gets a
        // stamp the session's watermark allocated, is validated, goes
        // through the WAL, and reaches the feed and sealed cuts like any
        // other commit. A made-up stamp in another writer's session could
        // collide with one that writer mints later, or sit behind cursors.
        let applied = if result.applied.is_empty() {
            Vec::new()
        } else {
            let session = self.open_session()?;
            let mut applied = Vec::with_capacity(result.applied.len());
            for claim in result.applied {
                // Written here now, whatever import the branch copied it from.
                let claim = claim.with_origin(None);
                let revision = self.assert_claim(&session, claim.clone())?;
                applied.push(claim.at_revision(revision));
            }
            self.commit(&session)?;
            applied
        };
        Ok(MergeResult {
            applied,
            conflicts: result.conflicts,
        })
    }
}
