//! Checkpoint record of fsynced shard and commit-log lengths.
//!
//! `meta/checkpoint.bin` is written after every shard `sync` succeeds. Open
//! uses those lengths as the floor below which a bad shard or commit-log
//! record is corruption, not a torn tail.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 8] = b"IDB_CKPT";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointRecord {
    pub shards: Vec<(u16, u64)>,
    pub commits_len: u64,
}

impl CheckpointRecord {
    pub fn shard_len(&self, index: u16) -> Option<u64> {
        self.shards
            .iter()
            .find(|(shard, _)| *shard == index)
            .map(|(_, len)| *len)
    }
}

fn path(root: &Path) -> PathBuf {
    root.join("meta").join("checkpoint.bin")
}

fn tmp_path(root: &Path) -> PathBuf {
    root.join("meta").join("checkpoint.bin.tmp")
}

fn encode(record: &CheckpointRecord) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&(record.shards.len() as u16).to_le_bytes());
    for (index, len) in &record.shards {
        body.extend_from_slice(&index.to_le_bytes());
        body.extend_from_slice(&len.to_le_bytes());
    }
    body.extend_from_slice(&record.commits_len.to_le_bytes());
    let hash = blake3::hash(&body);
    let mut out = Vec::from(MAGIC.as_slice());
    out.extend_from_slice(&body);
    out.extend_from_slice(hash.as_bytes());
    out
}

fn decode(bytes: &[u8]) -> io::Result<CheckpointRecord> {
    if bytes.len() < MAGIC.len() + 2 + 8 + 32 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "checkpoint.bin truncated",
        ));
    }
    if &bytes[..MAGIC.len()] != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "checkpoint.bin magic mismatch",
        ));
    }
    let body = &bytes[MAGIC.len()..bytes.len() - 32];
    let hash = &bytes[bytes.len() - 32..];
    if blake3::hash(body).as_bytes() != hash {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "checkpoint.bin checksum mismatch",
        ));
    }
    let mut pos = 0usize;
    let count = read_u16(body, &mut pos)? as usize;
    let mut shards = Vec::with_capacity(count);
    for _ in 0..count {
        let index = read_u16(body, &mut pos)?;
        let len = read_u64(body, &mut pos)?;
        shards.push((index, len));
    }
    let commits_len = read_u64(body, &mut pos)?;
    Ok(CheckpointRecord {
        shards,
        commits_len,
    })
}

fn read_u16(bytes: &[u8], pos: &mut usize) -> io::Result<u16> {
    let slice = take(bytes, pos, 2)?;
    Ok(u16::from_le_bytes(slice.try_into().unwrap()))
}

fn read_u64(bytes: &[u8], pos: &mut usize) -> io::Result<u64> {
    let slice = take(bytes, pos, 8)?;
    Ok(u64::from_le_bytes(slice.try_into().unwrap()))
}

fn take<'a>(bytes: &'a [u8], pos: &mut usize, n: usize) -> io::Result<&'a [u8]> {
    let end = pos
        .checked_add(n)
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "checkpoint.bin truncated"))?;
    if end > bytes.len() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "checkpoint.bin truncated",
        ));
    }
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

fn fsync_meta_dir(root: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(root.join("meta"))?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = root;
    }
    Ok(())
}

/// Write `checkpoint.bin` atomically: tmp, fsync, rename.
pub fn write(root: &Path, record: &CheckpointRecord) -> io::Result<()> {
    let dir = root.join("meta");
    fs::create_dir_all(&dir)?;
    let tmp = tmp_path(root);
    let bytes = encode(record);
    {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path(root))?;
    fsync_meta_dir(root)?;
    Ok(())
}

pub fn load(root: &Path) -> io::Result<Option<CheckpointRecord>> {
    let path = path(root);
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    Ok(Some(decode(&bytes)?))
}

/// Drop an interrupted rewrite. The previous `checkpoint.bin` is intact.
pub fn discard_tmp(root: &Path) {
    let tmp = tmp_path(root);
    if tmp.exists() {
        let _ = fs::remove_file(tmp);
    }
}

pub fn current_commits_len(root: &Path) -> u64 {
    fs::metadata(root.join("meta").join("commits.bin"))
        .map(|meta| meta.len())
        .unwrap_or(0)
}

pub fn current_shard_len(root: &Path, index: usize) -> u64 {
    fs::metadata(crate::write_queue::shard_path(root, index))
        .map(|meta| meta.len())
        .unwrap_or(0)
}
