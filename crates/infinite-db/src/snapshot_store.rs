//! Snapshot files under `snapshots/{id}.cut`.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::snapshot::{Snapshot, decode_snapshot, encode_snapshot};

pub fn save_snapshot(root: &Path, snapshot: &Snapshot) -> io::Result<()> {
    let path = path_for(root, snapshot.id);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, encode_snapshot(snapshot))?;
    fs::rename(tmp, path)
}

pub fn load_snapshot(root: &Path, id: u64) -> io::Result<Snapshot> {
    let bytes = fs::read(path_for(root, id))?;
    decode_snapshot(&bytes).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot cut could not be decoded",
        )
    })
}

pub fn next_snapshot_id(root: &Path) -> io::Result<u64> {
    let dir = root.join("snapshots");
    if !dir.exists() {
        return Ok(1);
    }
    let mut max = 0u64;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let text = name.to_string_lossy();
        if let Some(stem) = text.strip_suffix(".cut") {
            if let Ok(id) = stem.parse::<u64>() {
                max = max.max(id);
            }
        }
    }
    Ok(max.saturating_add(1).max(1))
}

fn path_for(root: &Path, id: u64) -> PathBuf {
    root.join("snapshots").join(format!("{id}.cut"))
}
