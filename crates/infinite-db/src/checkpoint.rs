//! Checkpoint record of fsynced shard and commit-log lengths.
//!
//! `meta/checkpoint.bin` is written after every shard `sync` succeeds. Open
//! uses those lengths as the floor below which a bad shard or commit-log
//! record is corruption, not a torn tail.
//!
//! A seal moves the tail into a block and truncates the tail, so a tail
//! length is only a floor for the tail it was measured on. Version 2 records
//! each shard's next block number with its length. On open, a block numbered
//! at or above it was sealed after the checkpoint, and that shard's floor no
//! longer applies (audit C2). A version 1 record has no block numbers and
//! keeps the old rule.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const MAGIC_V1: &[u8; 8] = b"IDB_CKPT";
const MAGIC_V2: &[u8; 8] = b"IDB_CKP2";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointRecord {
    /// `(shard, fsynced tail length)`.
    pub shards: Vec<(u16, u64)>,
    /// `(shard, next block number)` when the tail lengths were taken. Empty
    /// for a version 1 record.
    pub blocks: Vec<(u16, u64)>,
    pub commits_len: u64,
}

impl CheckpointRecord {
    pub fn shard_len(&self, index: u16) -> Option<u64> {
        self.shards
            .iter()
            .find(|(shard, _)| *shard == index)
            .map(|(_, len)| *len)
    }

    pub fn next_block(&self, index: u16) -> Option<u64> {
        self.blocks
            .iter()
            .find(|(shard, _)| *shard == index)
            .map(|(_, next)| *next)
    }

    /// The fsynced tail length that still bounds `index`'s tail, given the
    /// highest block number now on disk for that shard.
    ///
    /// `None` when no checkpoint covers the shard, or when a block sealed
    /// after the checkpoint truncated the tail that length was measured on.
    pub fn tail_floor(&self, index: u16, newest_block: Option<u64>) -> Option<u64> {
        let len = self.shard_len(index)?;
        match (self.next_block(index), newest_block) {
            (Some(next), Some(newest)) if newest >= next => None,
            _ => Some(len),
        }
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
        let next = record.next_block(*index).unwrap_or(0);
        body.extend_from_slice(&next.to_le_bytes());
    }
    body.extend_from_slice(&record.commits_len.to_le_bytes());
    let hash = blake3::hash(&body);
    let mut out = Vec::from(MAGIC_V2.as_slice());
    out.extend_from_slice(&body);
    out.extend_from_slice(hash.as_bytes());
    out
}

fn decode(bytes: &[u8]) -> io::Result<CheckpointRecord> {
    if bytes.len() < MAGIC_V2.len() + 2 + 8 + 32 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "checkpoint.bin truncated",
        ));
    }
    let v2 = match &bytes[..MAGIC_V2.len()] {
        magic if magic == MAGIC_V2 => true,
        magic if magic == MAGIC_V1 => false,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "checkpoint.bin magic mismatch",
            ));
        }
    };
    let body = &bytes[MAGIC_V2.len()..bytes.len() - 32];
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
    let mut blocks = Vec::new();
    for _ in 0..count {
        let index = read_u16(body, &mut pos)?;
        let len = read_u64(body, &mut pos)?;
        shards.push((index, len));
        if v2 {
            blocks.push((index, read_u64(body, &mut pos)?));
        }
    }
    let commits_len = read_u64(body, &mut pos)?;
    Ok(CheckpointRecord {
        shards,
        blocks,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn record() -> CheckpointRecord {
        CheckpointRecord {
            shards: vec![(0, 400), (1, 8)],
            blocks: vec![(0, 3), (1, 1)],
            commits_len: 99,
        }
    }

    #[test]
    fn a_v2_record_roundtrips() {
        assert_eq!(decode(&encode(&record())).unwrap(), record());
    }

    #[test]
    fn a_v1_record_still_loads_without_block_numbers() {
        let mut body = Vec::new();
        body.extend_from_slice(&1u16.to_le_bytes());
        body.extend_from_slice(&0u16.to_le_bytes());
        body.extend_from_slice(&400u64.to_le_bytes());
        body.extend_from_slice(&99u64.to_le_bytes());
        let mut bytes = MAGIC_V1.to_vec();
        bytes.extend_from_slice(&body);
        bytes.extend_from_slice(blake3::hash(&body).as_bytes());
        let loaded = decode(&bytes).unwrap();
        assert_eq!(loaded.shard_len(0), Some(400));
        assert!(loaded.blocks.is_empty());
        assert_eq!(loaded.tail_floor(0, Some(10)), Some(400));
    }

    #[test]
    fn a_block_sealed_after_the_checkpoint_lifts_the_floor() {
        let record = record();
        assert_eq!(record.tail_floor(0, None), Some(400));
        assert_eq!(record.tail_floor(0, Some(2)), Some(400));
        assert_eq!(record.tail_floor(0, Some(3)), None);
        assert_eq!(record.tail_floor(7, Some(3)), None);
    }
}
