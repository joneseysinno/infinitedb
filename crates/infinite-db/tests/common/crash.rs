//! Crash simulation for the 0.5.2 audit tests.
//!
//! After `meta/checkpoint.bin` exists, [`lose_unsynced`] truncates each shard
//! and `commits.bin` to the lengths that checkpoint recorded. Until then,
//! tests capture lengths with [`capture_checkpointed`].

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

/// Leave `db` as a killed process would: nothing is flushed or closed.
///
/// The threads of a forgotten database run on, unlike a dead one's, and a
/// seal behind the last commit still writes its block and shortens its shard
/// log. This waits for it, so that nobody changes the files under the next
/// open.
#[allow(dead_code)]
pub fn die(db: infinite_db::Database) {
    while db.testing_is_sealing() {
        std::thread::yield_now();
    }
    db.testing_release_folder();
    std::mem::forget(db);
}

/// Record the lengths a later crash is allowed to keep.
pub fn capture_checkpointed(root: &Path) {
    if let Ok(Some(record)) = infinite_db::checkpoint::load(&infinite_db::open::testing_root(root))
    {
        let mut shards = BTreeMap::new();
        for (index, len) in record.shards {
            shards.insert(index, len);
        }
        captures()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(
                root.to_path_buf(),
                Captured {
                    shards,
                    commits: record.commits_len,
                },
            );
        return;
    }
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

fn apply_capture(root: &Path, captured: &Captured) {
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

/// Drop every byte that a checkpoint has not fsynced: shard tails past
/// their checkpointed length and `commits.bin` past its checkpointed length.
pub fn lose_unsynced(root: &Path) {
    if let Ok(Some(record)) = infinite_db::checkpoint::load(&infinite_db::open::testing_root(root))
    {
        let mut shards = BTreeMap::new();
        for (index, len) in record.shards {
            shards.insert(index, len);
        }
        apply_capture(
            root,
            &Captured {
                shards,
                commits: record.commits_len,
            },
        );
        return;
    }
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
    apply_capture(root, &captured);
}
