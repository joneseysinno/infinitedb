//! Crash simulation for the 0.5.2 audit tests.
//!
//! Until `meta/checkpoint.bin` exists, tests capture shard and `commits.bin`
//! lengths after a checkpoint (or after open). [`lose_unsynced`] then drops
//! every byte those files gained since that capture.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

#[derive(Clone, Debug)]
struct Captured {
    shards: BTreeMap<u16, u64>,
    commits: u64,
}

fn captures() -> &'static Mutex<BTreeMap<PathBuf, Captured>> {
    static CAPTURES: OnceLock<Mutex<BTreeMap<PathBuf, Captured>>> = OnceLock::new();
    CAPTURES.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn shard_dir(root: &Path) -> PathBuf {
    root.join("shards")
}

fn commits_path(root: &Path) -> PathBuf {
    root.join("meta").join("commits.bin")
}

fn file_len(path: &Path) -> u64 {
    fs::metadata(path).map(|meta| meta.len()).unwrap_or(0)
}

/// Record the lengths a later crash is allowed to keep.
pub fn capture_checkpointed(root: &Path) {
    let mut shards = BTreeMap::new();
    if let Ok(entries) = fs::read_dir(shard_dir(root)) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let text = name.to_string_lossy();
            let Some(stem) = text.strip_suffix(".log") else {
                continue;
            };
            let Ok(index) = stem.parse::<u16>() else {
                continue;
            };
            shards.insert(index, file_len(&entry.path()));
        }
    }
    let captured = Captured {
        shards,
        commits: file_len(&commits_path(root)),
    };
    captures()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(root.to_path_buf(), captured);
}

fn truncate_file(path: &Path, len: u64) {
    if !path.exists() {
        return;
    }
    let mut file = OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap_or_else(|err| panic!("open {} to truncate: {err}", path.display()));
    file.set_len(len)
        .unwrap_or_else(|err| panic!("set_len {} to {len}: {err}", path.display()));
    file.seek(SeekFrom::Start(len)).ok();
    file.flush().ok();
}

/// Drop every byte that a checkpoint has not fsynced: shard tails past
/// their checkpointed length and `commits.bin` past its checkpointed length.
pub fn lose_unsynced(root: &Path) {
    let captured = captures()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .get(&root.to_path_buf())
        .cloned();
    let Some(captured) = captured else {
        panic!(
            "lose_unsynced: capture_checkpointed was not called for {}",
            root.display()
        );
    };
    if let Ok(entries) = fs::read_dir(shard_dir(root)) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let text = name.to_string_lossy();
            let Some(stem) = text.strip_suffix(".log") else {
                continue;
            };
            let Ok(index) = stem.parse::<u16>() else {
                continue;
            };
            let keep = captured.shards.get(&index).copied().unwrap_or(0);
            truncate_file(&entry.path(), keep);
        }
    }
    truncate_file(&commits_path(root), captured.commits);
}
