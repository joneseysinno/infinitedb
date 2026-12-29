//! Split a shard of a closed database (D-050-48).
//!
//! The split runs recovery first, so every committed claim is in a shard
//! file. It then writes the parent's claims into two child shards under new
//! shard ids, and commits by renaming `meta/routing.bin`. A crash before the
//! rename leaves the old layout and two unnamed shard directories, which
//! open ignores and the next split clears. A crash after it leaves the
//! parent's files unnamed, removed by the next split or left harmlessly.
//!
//! The database must not be open in any process while this runs.

use crate::sealed::Root;
use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::Path;

use crate::block::SealedBlock;
use crate::block_codec::write_block_in;
use crate::claim::Claim;
use crate::engine_error::EngineError;
use crate::open::{OpenOptions, recover};
use crate::routing::{self, Router};
use crate::shard_log::shard_path;

/// Claims per child block written by a split.
pub(crate) const SPLIT_BLOCK_CLAIMS: usize = 65_536;

/// Split shard `shard` of the closed database at `root` into two shards.
/// Returns the two new shard ids: the one that keeps the parent's residue,
/// then the one that takes the next bit. `options.shard_count` must be the
/// database's base count, as for any open.
pub fn split_shard(
    root: &Path,
    options: OpenOptions,
    shard: u16,
) -> Result<(u16, u16), EngineError> {
    let _lock = crate::folder_lock::FolderLock::take(root)?;
    let cache = std::sync::Arc::new(crate::block_cache::BlockCache::new(None));
    let mut recovered = recover(root, options, &cache)?;
    let root = &recovered.root;
    let router = recovered.router.clone();
    let position = router.position(shard).ok_or_else(|| {
        EngineError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("shard {shard} is not a live shard"),
        ))
    })?;
    let tail = recovered.tails.swap_remove(position);
    let loaded = recovered.blocks.swap_remove(position);
    if let Some((id, reason)) = loaded.corrupt.first() {
        return Err(EngineError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("shard {shard} has an unreadable block {id:?}: {reason}"),
        )));
    }
    let mut seen = HashSet::new();
    let mut claims: Vec<Claim> = Vec::new();
    // Newest block first, so a claim a crashed compaction left twice is
    // taken once (D-050-30).
    for block in loaded.blocks.iter().rev() {
        for claim in block.decoded().claims() {
            if seen.insert(claim.residence_key()) {
                claims.push(claim.clone());
            }
        }
    }
    for claim in tail {
        if seen.insert(claim.residence_key()) {
            claims.push(claim);
        }
    }

    let (low, high) = fresh_ids(root, &router)?;
    let next = router.split(shard, low, high)?;
    let low_at = next.position(low).expect("split names its child");
    let mut halves: [Vec<Claim>; 2] = [Vec::new(), Vec::new()];
    for claim in claims {
        let side = usize::from(next.route(claim.id()) != low_at);
        halves[side].push(claim);
    }

    let [low_half, high_half] = halves;
    for (child, half) in [(low, low_half), (high, high_half)] {
        clear_shard_files(root, child)?;
        for (local, chunk) in (1u64..).zip(half.chunks(SPLIT_BLOCK_CLAIMS)) {
            let block = SealedBlock::seal(child, local, chunk.to_vec());
            write_block_in(root, &block)?;
        }
    }
    crate::fsio::sync_parent(&shard_path(root, 0))?;

    // Commit: a 6 build must refuse from here on, then the rename.
    crate::format::ensure_v7(root)?;
    routing::write(root, &next)?;

    // The parent's files are no longer named by the router.
    clear_shard_files(root, shard)?;
    Ok((low, high))
}

/// Two shard ids above every live leaf and every file under `shards/`.
pub(crate) fn fresh_ids(root: &(impl Root + ?Sized), router: &Router) -> io::Result<(u16, u16)> {
    let mut top = router
        .leaves()
        .iter()
        .map(|leaf| leaf.shard)
        .max()
        .unwrap_or(0);
    let dir = root.path().join("shards");
    if dir.exists() {
        for entry in fs::read_dir(&dir)? {
            let name = entry?.file_name();
            let text = name.to_string_lossy();
            let stem = text.strip_suffix(".log").unwrap_or(&text);
            if let Ok(id) = stem.parse::<u16>() {
                top = top.max(id);
            }
        }
    }
    let low = top
        .checked_add(1)
        .ok_or_else(|| io::Error::other("no shard ids left"))?;
    let high = low
        .checked_add(1)
        .ok_or_else(|| io::Error::other("no shard ids left"))?;
    Ok((low, high))
}

/// Remove a shard's tail log and block directory, if they exist.
pub(crate) fn clear_shard_files(root: &(impl Root + ?Sized), shard: u16) -> io::Result<()> {
    let log = shard_path(root, usize::from(shard));
    if log.exists() {
        fs::remove_file(&log)?;
    }
    let dir = root.path().join("shards").join(shard.to_string());
    if dir.exists() {
        fs::remove_dir_all(&dir)?;
    }
    Ok(())
}
