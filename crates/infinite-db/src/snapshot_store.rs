//! Snapshot files under `snapshots/{id}.cut`.

use crate::sealed::Root;
use std::fs;
use std::io;
use std::path::PathBuf;

use crate::snapshot::{Snapshot, decode_snapshot, encode_snapshot};

pub fn save_snapshot(root: &(impl Root + ?Sized), snapshot: &Snapshot) -> io::Result<()> {
    crate::format::write_state(
        root,
        &path_for(root, snapshot.id),
        &encode_snapshot(snapshot),
    )
}

pub fn load_snapshot(root: &(impl Root + ?Sized), id: u64) -> io::Result<Snapshot> {
    let bytes = crate::format::read_state(root, &path_for(root, id))?;
    decode_snapshot(&bytes).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot cut could not be decoded",
        )
    })
}

fn snapshot_ids(root: &(impl Root + ?Sized)) -> io::Result<Vec<u64>> {
    let dir = root.path().join("snapshots");
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let text = name.to_string_lossy();
        if let Some(id) = text.strip_suffix(".cut").and_then(|stem| stem.parse().ok()) {
            ids.push(id);
        }
    }
    Ok(ids)
}

pub(crate) fn snapshot_paths(root: &(impl Root + ?Sized)) -> io::Result<Vec<PathBuf>> {
    let ids = snapshot_ids(root)?;
    Ok(ids.into_iter().map(|id| path_for(root, id)).collect())
}

pub fn next_snapshot_id(root: &(impl Root + ?Sized)) -> io::Result<u64> {
    let max = snapshot_ids(root)?.into_iter().max().unwrap_or(0);
    Ok(max.saturating_add(1).max(1))
}

fn path_for(root: &(impl Root + ?Sized), id: u64) -> PathBuf {
    root.path().join("snapshots").join(format!("{id}.cut"))
}
