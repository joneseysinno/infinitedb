//! The tail log of one shard: `shards/{id}.log`.
//!
//! A record is `len: u32`, the claim's bytes and, in a checked log,
//! `blake3[..8]` over the length and the claim (D-050-76). The file's magic
//! says which: format 10 databases write checked logs, older ones plain
//! logs, where damage that still decodes as a claim cannot be told from the
//! claim that was written.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::claim::Claim;
use crate::claim_codec::{decode_claim, encode_claim};

pub(crate) const MAGIC_LEN: u64 = 8;
const PLAIN_MAGIC: &[u8; 8] = b"IDB_SHRD";
const CHECKED_MAGIC: &[u8; 8] = b"IDB_TLOG";
const SUM_BYTES: usize = 8;
/// Records are gathered into writes of about this size.
const WRITE_BYTES: usize = 1 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogFormat {
    Plain,
    Checked,
}

impl LogFormat {
    /// What a new log in the database at `root` is written as.
    pub(crate) fn of_database(root: &Path) -> io::Result<Self> {
        Ok(if crate::format::is_checked(root)? {
            Self::Checked
        } else {
            Self::Plain
        })
    }

    fn magic(self) -> &'static [u8; 8] {
        match self {
            Self::Plain => PLAIN_MAGIC,
            Self::Checked => CHECKED_MAGIC,
        }
    }

    fn of_magic(magic: &[u8]) -> Option<Self> {
        [Self::Plain, Self::Checked]
            .into_iter()
            .find(|format| format.magic() == magic)
    }

    fn sum_bytes(self) -> usize {
        match self {
            Self::Plain => 0,
            Self::Checked => SUM_BYTES,
        }
    }

    fn put(self, claim: &Claim, out: &mut Vec<u8>) -> io::Result<()> {
        let bytes = encode_claim(claim);
        let len = u32::try_from(bytes.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "claim encoding exceeds u32")
        })?;
        let start = out.len();
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&bytes);
        if self == Self::Checked {
            let sum = blake3::hash(&out[start..]);
            out.extend_from_slice(&sum.as_bytes()[..SUM_BYTES]);
        }
        Ok(())
    }

    /// The claim of the record at the start of `bytes` and the record's
    /// length, or why there is none.
    fn take(self, bytes: &[u8]) -> Result<(Claim, usize), &'static str> {
        const SHORT: &str = "ends early";
        let len = bytes.get(..4).ok_or(SHORT)?;
        let len = u32::from_le_bytes(len.try_into().expect("4 bytes")) as usize;
        if len == 0 {
            return Err("has no length");
        }
        let body = 4usize.checked_add(len).ok_or(SHORT)?;
        let end = body.checked_add(self.sum_bytes()).ok_or(SHORT)?;
        let record = bytes.get(..end).ok_or(SHORT)?;
        let (covered, sum) = record.split_at(body);
        if self == Self::Checked && blake3::hash(covered).as_bytes()[..SUM_BYTES] != *sum {
            return Err("fails its checksum");
        }
        let claim = decode_claim(&covered[4..]).map_err(|_| "does not decode")?;
        Ok((claim, end))
    }
}

pub(crate) fn shard_path(root: &Path, index: usize) -> PathBuf {
    root.join("shards").join(format!("{index}.log"))
}

/// An open tail log, positioned at its end.
pub struct ShardLog {
    path: PathBuf,
    file: File,
    format: LogFormat,
    /// Something was written since the last fsync.
    dirty: bool,
    /// The file was renamed into place and its directory not yet synced.
    dir_behind: bool,
}

impl ShardLog {
    /// Open the log at `path`. One that does not exist yet, or is empty, is
    /// started as `fresh`.
    pub(crate) fn open(path: &Path, fresh: LogFormat) -> io::Result<Self> {
        let (mut file, created) = crate::fsio::open_or_create(path)?;
        let format = if file.metadata()?.len() == 0 {
            file.write_all(fresh.magic())?;
            file.sync_all()?;
            fresh
        } else {
            let mut magic = [0u8; MAGIC_LEN as usize];
            file.seek(SeekFrom::Start(0))?;
            file.read_exact(&mut magic)?;
            LogFormat::of_magic(&magic).ok_or_else(bad_magic)?
        };
        if created {
            crate::fsio::sync_parent(path)?;
        }
        file.seek(SeekFrom::End(0))?;
        Ok(Self {
            path: path.to_path_buf(),
            file,
            format,
            // Whoever wrote what is there may not have synced it.
            dirty: true,
            dir_behind: false,
        })
    }

    /// Append `claims`. On a failed write the file is cut back to where it
    /// was: later appends must not land after a torn record, because the
    /// loader stops at the first bad record and a checkpoint past it would
    /// make the shard unopenable (H3).
    pub(crate) fn append(&mut self, claims: &[Claim]) -> io::Result<()> {
        let start = self.file.seek(SeekFrom::End(0))?;
        self.dirty = true;
        let written = self.write_records(claims);
        if written.is_err() {
            let _ = self.file.set_len(start);
            let _ = self.file.seek(SeekFrom::Start(start));
        }
        written
    }

    fn write_records(&mut self, claims: &[Claim]) -> io::Result<()> {
        let mut out = Vec::new();
        for claim in claims {
            self.format.put(claim, &mut out)?;
            if out.len() >= WRITE_BYTES {
                self.file.write_all(&out)?;
                out.clear();
            }
        }
        self.file.write_all(&out)
    }

    pub(crate) fn sync(&mut self) -> io::Result<()> {
        if self.dirty {
            self.file.sync_all()?;
            self.dirty = false;
        }
        if self.dir_behind {
            crate::fsio::sync_parent(&self.path)?;
            self.dir_behind = false;
        }
        Ok(())
    }

    pub(crate) fn len(&mut self) -> io::Result<u64> {
        self.file.seek(SeekFrom::End(0))
    }

    /// Drop every record but `claims`. On an error before the swap the log
    /// still holds all it held.
    pub(crate) fn replace(&mut self, claims: &[Claim]) -> io::Result<()> {
        if claims.is_empty() {
            // Needs no free space.
            self.dirty = true;
            self.file.set_len(MAGIC_LEN)?;
            self.file.seek(SeekFrom::Start(MAGIC_LEN))?;
            return self.sync();
        }
        let tmp = self.path.with_extension("log.tmp");
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&tmp)?;
        let mut next = Self {
            path: self.path.clone(),
            file,
            format: self.format,
            dirty: false,
            dir_behind: true,
        };
        let swapped = (|| {
            next.file.write_all(self.format.magic())?;
            next.write_records(claims)?;
            next.file.sync_all()?;
            std::fs::rename(&tmp, &self.path)
        })();
        if let Err(err) = swapped {
            let _ = std::fs::remove_file(&tmp);
            return Err(err);
        }
        // The handle follows the rename, so nothing is reopened here.
        *self = next;
        self.sync()
    }
}

/// What a tail log held up to its first bad record.
#[derive(Debug, Default)]
pub(crate) struct LoadedLog {
    pub claims: Vec<Claim>,
    /// Where the good records end.
    pub end: u64,
    /// `None` for a log that is missing or was never started.
    pub format: Option<LogFormat>,
}

/// Read records until the first bad one. A stop at or past `synced_len` (or
/// with no checkpoint) is a torn tail: the session logs still hold what was
/// there. A stop below `synced_len` is corruption.
pub(crate) fn load(path: &Path, index: u16, synced_len: Option<u64>) -> io::Result<LoadedLog> {
    let mut loaded = LoadedLog::default();
    let mut why = "is missing";
    if path.exists() {
        let bytes = std::fs::read(path)?;
        if let Some(magic) = bytes.get(..MAGIC_LEN as usize) {
            let format = LogFormat::of_magic(magic).ok_or_else(bad_magic)?;
            loaded.format = Some(format);
            let mut at = MAGIC_LEN as usize;
            while at < bytes.len() {
                match format.take(&bytes[at..]) {
                    Ok((claim, len)) => {
                        loaded.claims.push(claim);
                        at += len;
                    }
                    Err(reason) => {
                        why = reason;
                        break;
                    }
                }
            }
            loaded.end = at as u64;
        }
    }
    if synced_len.is_some_and(|floor| loaded.end < floor) && path.exists() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "shard {index} corrupt below its checkpointed length: the record at byte {} {why}; \
                 restore the ledger from a backup, or keep what is readable with \
                 Database::repair_shard_logs",
                loaded.end
            ),
        ));
    }
    Ok(loaded)
}

/// Whether the log at `path` exists and has checksums.
pub(crate) fn is_checked(path: &Path) -> io::Result<bool> {
    if !path.exists() {
        return Ok(false);
    }
    let mut magic = [0u8; MAGIC_LEN as usize];
    Ok(File::open(path)?.read_exact(&mut magic).is_ok() && &magic == CHECKED_MAGIC)
}

fn bad_magic() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "shard log magic mismatch")
}

pub(crate) fn truncate(path: &Path, len: u64) -> io::Result<()> {
    if !path.exists() {
        return Ok(());
    }
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_all()
}

/// Replace the log at `path` with a checked one that holds `claims`.
pub(crate) fn rewrite_checked(path: &Path, claims: &[Claim]) -> io::Result<u64> {
    let mut out = CHECKED_MAGIC.to_vec();
    for claim in claims {
        LogFormat::Checked.put(claim, &mut out)?;
    }
    crate::fsio::write_atomic(path, &out)?;
    Ok(out.len() as u64)
}

/// Every record of a checked log that passes its checksum, and the byte
/// ranges between them that do not.
pub(crate) fn salvage(bytes: &[u8]) -> io::Result<(Vec<Claim>, Vec<std::ops::Range<u64>>)> {
    let magic = bytes.get(..MAGIC_LEN as usize).unwrap_or_default();
    if magic == PLAIN_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "this shard log has no checksums, so good records cannot be told from bad ones",
        ));
    }
    // The magic itself may be what is damaged.
    let mut at = MAGIC_LEN as usize;
    let mut claims = Vec::new();
    let mut lost: Vec<std::ops::Range<u64>> = Vec::new();
    while at < bytes.len() {
        if let Ok((claim, len)) = LogFormat::Checked.take(&bytes[at..]) {
            claims.push(claim);
            at += len;
            continue;
        }
        // The length may be damaged too: look for the next record byte by
        // byte. Every length but a real one fails here, nearly always by
        // running past the end.
        match lost.last_mut() {
            Some(last) if last.end == at as u64 => last.end += 1,
            _ => lost.push(at as u64..at as u64 + 1),
        }
        at += 1;
    }
    Ok((claims, lost))
}

/// What [`crate::write::Database::repair_shard_logs`] did to one log.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShardRepair {
    pub shard: u16,
    /// Claims that were readable and are kept.
    pub kept: usize,
    /// Byte ranges of the damaged log that held no readable record.
    pub lost: Vec<std::ops::Range<u64>>,
    /// The log as it was found.
    pub damaged_copy: PathBuf,
}

/// Drop what is unreadable from the logs of the closed database at `root`.
pub(crate) fn repair(root: &Path) -> io::Result<Vec<ShardRepair>> {
    let Some(mut checkpoint) = crate::checkpoint::load(root)? else {
        // Nothing is relied on yet: open reads each log up to its first bad
        // record and the session logs give back the rest.
        return Ok(Vec::new());
    };
    let mut repairs = Vec::new();
    for at in 0..checkpoint.shards.len() {
        let shard = checkpoint.shards[at].0;
        let path = shard_path(root, usize::from(shard));
        if !path.exists() {
            continue;
        }
        let newest = crate::block_codec::load_shard_blocks(root, shard)?.newest_local;
        let Some(floor) = checkpoint.tail_floor(shard, newest) else {
            continue;
        };
        let bytes = std::fs::read(&path)?;
        let len = bytes.len() as u64;
        if load(&path, shard, Some(floor)).is_ok() {
            continue;
        }
        let (claims, mut lost) = salvage(&bytes)?;
        if len < floor {
            lost.push(len..floor);
        }
        let damaged_copy = keep_copy(&path)?;
        // Until the checkpoint is replaced, the shorter log is still below
        // its floor, so an open refuses it and this can run again.
        checkpoint.shards[at].1 = rewrite_checked(&path, &claims)?;
        repairs.push(ShardRepair {
            shard,
            kept: claims.len(),
            lost,
            damaged_copy,
        });
    }
    if !repairs.is_empty() {
        crate::checkpoint::write(root, &checkpoint)?;
    }
    Ok(repairs)
}

/// Where [`keep_copy`] puts the copy number `n` of `path`.
pub(crate) fn damaged_name(path: &Path, n: u32) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(format!(".damaged{n}"));
    name.into()
}

/// Copy `path` beside itself under a name no earlier copy has.
pub(crate) fn keep_copy(path: &Path) -> io::Result<PathBuf> {
    let copy = (1..)
        .map(|n| damaged_name(path, n))
        .find(|copy| !copy.exists())
        .expect("a free name");
    std::fs::copy(path, &copy)?;
    File::open(&copy)?.sync_all()?;
    crate::fsio::sync_parent(&copy)?;
    Ok(copy)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kind::Kind;
    use crate::{NodeId, RevisionId, SpaceId};

    fn claim(id: u128) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(id as u64),
            SpaceId(1),
            Kind::new("k"),
        )
        .with_payload(vec![id as u8; 40])
    }

    fn log(dir: &Path, format: LogFormat, count: u128) -> PathBuf {
        let path = shard_path(dir, 0);
        let mut log = ShardLog::open(&path, format).unwrap();
        log.append(&(1..=count).map(claim).collect::<Vec<_>>())
            .unwrap();
        path
    }

    #[test]
    fn both_formats_read_back_and_keep_their_format() {
        for format in [LogFormat::Plain, LogFormat::Checked] {
            let dir = tempfile::tempdir().unwrap();
            let path = log(dir.path(), format, 5);
            // `fresh` does not matter for a log that exists.
            let mut again = ShardLog::open(&path, LogFormat::Checked).unwrap();
            again.append(&[claim(6)]).unwrap();
            let len = again.len().unwrap();
            let loaded = load(&path, 0, Some(len)).unwrap();
            assert_eq!(loaded.claims, (1..=6).map(claim).collect::<Vec<_>>());
            assert_eq!((loaded.end, loaded.format), (len, Some(format)));
        }
    }

    #[test]
    fn a_checked_log_notices_every_flipped_bit() {
        let dir = tempfile::tempdir().unwrap();
        let path = log(dir.path(), LogFormat::Checked, 3);
        let good = std::fs::read(&path).unwrap();
        for at in 0..good.len() * 8 {
            let mut bad = good.clone();
            bad[at / 8] ^= 1 << (at % 8);
            std::fs::write(&path, &bad).unwrap();
            assert!(
                load(&path, 0, Some(good.len() as u64)).is_err(),
                "bit {at} flipped unnoticed"
            );
        }
    }

    #[test]
    fn salvage_loses_only_the_damaged_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = log(dir.path(), LogFormat::Checked, 5);
        let good = std::fs::read(&path).unwrap();
        let record = (good.len() - 8) / 5;
        // Once in the length, once in the claim.
        for into in [1, 60] {
            let mut bad = good.clone();
            bad[8 + 2 * record + into] ^= 4;
            let (kept, lost) = salvage(&bad).unwrap();
            assert_eq!(kept, [1, 2, 4, 5].map(claim));
            let start = (8 + 2 * record) as u64;
            assert_eq!(lost, vec![start..start + record as u64]);
        }
    }
}
