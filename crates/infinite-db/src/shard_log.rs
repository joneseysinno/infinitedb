//! The tail log of one shard: `shards/{id}.log`.
//!
//! A record is `len: u32`, the claim's bytes and, in a checked log,
//! `blake3[..8]` over the length and the claim (D-050-76). The file's magic
//! says which: format 10 databases write checked logs, older ones plain
//! logs, where damage that still decodes as a claim cannot be told from the
//! claim that was written. In an encrypted database the log starts with a
//! sealed file's header and each record is one sealed piece (D-050-91).

use crate::sealed::{self, DbRoot, FileCipher, FileKind, Nonces, Root};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::claim::Claim;
use crate::claim_codec::{decode_claim, encode_claim};

const MAGIC_LEN: u64 = 8;
const PLAIN_MAGIC: &[u8; 8] = b"IDB_SHRD";
const CHECKED_MAGIC: &[u8; 8] = b"IDB_TLOG";
const SUM_BYTES: usize = 8;
/// Records are gathered into writes of about this size.
const WRITE_BYTES: usize = 1 << 20;

#[derive(Debug, Clone)]
pub(crate) enum LogFormat {
    Plain,
    Checked,
    Sealed(FileCipher),
}

impl LogFormat {
    /// How a new log at `path` in the database at `root` is written, and
    /// the bytes it starts with.
    fn fresh(root: &(impl Root + ?Sized), path: &Path) -> io::Result<(Self, Vec<u8>)> {
        if let Some((header, cipher)) = sealed::start(root, path, FileKind::ShardLog)? {
            return Ok((Self::Sealed(cipher), header.to_vec()));
        }
        Ok(if crate::format::is_checked(root)? {
            (Self::Checked, CHECKED_MAGIC.to_vec())
        } else {
            (Self::Plain, PLAIN_MAGIC.to_vec())
        })
    }

    /// How the log at `path` that begins with `bytes` is written.
    fn of_file(root: &(impl Root + ?Sized), path: &Path, bytes: &[u8]) -> io::Result<Self> {
        if let Some(cipher) = sealed::cipher(root, path, FileKind::ShardLog, bytes)? {
            return Ok(Self::Sealed(cipher));
        }
        match bytes.first_chunk() {
            Some(PLAIN_MAGIC) => Ok(Self::Plain),
            Some(CHECKED_MAGIC) => Ok(Self::Checked),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "shard log magic mismatch",
            )),
        }
    }

    /// Bytes before the first record.
    fn start(&self) -> u64 {
        match self {
            Self::Plain | Self::Checked => MAGIC_LEN,
            Self::Sealed(_) => sealed::HEADER as u64,
        }
    }

    fn sum_bytes(&self) -> usize {
        match self {
            Self::Checked => SUM_BYTES,
            Self::Plain | Self::Sealed(_) => 0,
        }
    }

    /// Append to `out` the record of `claim` that will stand at byte `at` of
    /// the file.
    fn put(
        &self,
        claim: &Claim,
        at: u64,
        out: &mut Vec<u8>,
        nonces: &mut Nonces,
    ) -> io::Result<()> {
        let bytes = encode_claim(claim);
        if let Self::Sealed(cipher) = self {
            return cipher.seal_record(at, &bytes, out, nonces);
        }
        let len = u32::try_from(bytes.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "claim encoding exceeds u32")
        })?;
        let start = out.len();
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&bytes);
        if matches!(self, Self::Checked) {
            let sum = blake3::hash(&out[start..]);
            out.extend_from_slice(&sum.as_bytes()[..SUM_BYTES]);
        }
        Ok(())
    }

    /// The claim of the record that starts at byte `at` of the log `bytes`,
    /// and the record's length, or why there is none.
    fn take(&self, bytes: &[u8], at: usize) -> Result<(Claim, usize), &'static str> {
        const SHORT: &str = "ends early";
        let bytes = &bytes[at..];
        if let Self::Sealed(cipher) = self {
            let (claim, len) = cipher.open_record(at as u64, bytes)?;
            return Ok((decode_claim(&claim).map_err(|_| "does not decode")?, len));
        }
        let len = bytes.get(..4).ok_or(SHORT)?;
        let len = u32::from_le_bytes(len.try_into().expect("4 bytes")) as usize;
        if len == 0 {
            return Err("has no length");
        }
        let body = 4usize.checked_add(len).ok_or(SHORT)?;
        let end = body.checked_add(self.sum_bytes()).ok_or(SHORT)?;
        let record = bytes.get(..end).ok_or(SHORT)?;
        let (covered, sum) = record.split_at(body);
        if matches!(self, Self::Checked) && blake3::hash(covered).as_bytes()[..SUM_BYTES] != *sum {
            return Err("fails its checksum");
        }
        let claim = decode_claim(&covered[4..]).map_err(|_| "does not decode")?;
        Ok((claim, end))
    }
}

/// Bytes before the first record of the logs of the database at `root`.
pub(crate) fn start_len(root: &(impl Root + ?Sized)) -> u64 {
    match root.vault() {
        Some(_) => sealed::HEADER as u64,
        None => MAGIC_LEN,
    }
}

pub(crate) fn shard_path(root: &(impl Root + ?Sized), index: usize) -> PathBuf {
    root.path().join("shards").join(format!("{index}.log"))
}

/// An open tail log, positioned at its end.
pub struct ShardLog {
    root: DbRoot,
    path: PathBuf,
    file: File,
    format: LogFormat,
    /// Something was written since the last fsync.
    dirty: bool,
    /// The file was renamed into place and its directory not yet synced.
    dir_behind: bool,
    /// An fsync failed. The kernel may have dropped what it could not write
    /// and still show it, and the next fsync would succeed without it. So no
    /// fsync of this file counts any more, only a new file does (D-050-98).
    lost: bool,
}

impl ShardLog {
    /// Open the log of shard `index`. One that does not exist yet, or is
    /// too short to hold a record, is started.
    pub(crate) fn open(root: &(impl Root + ?Sized), index: usize) -> io::Result<Self> {
        let path = shard_path(root, index);
        let (mut file, created) = crate::fsio::open_or_create(&path)?;
        let format = if file.metadata()?.len() < start_len(root) {
            let (format, start) = LogFormat::fresh(root, &path)?;
            file.set_len(0)?;
            file.write_all(&start)?;
            file.sync_all()?;
            format
        } else {
            let mut start = Vec::new();
            Read::by_ref(&mut file)
                .take(sealed::HEADER as u64)
                .read_to_end(&mut start)?;
            LogFormat::of_file(root, &path, &start)?
        };
        if created {
            crate::fsio::sync_parent(&path)?;
        }
        file.seek(SeekFrom::End(0))?;
        Ok(Self {
            root: DbRoot::of(root),
            path,
            file,
            format,
            // Whoever wrote what is there may not have synced it.
            dirty: true,
            dir_behind: false,
            lost: false,
        })
    }

    /// Append `claims`. On a failed write the file is cut back to where it
    /// was: later appends must not land after a torn record, because the
    /// loader stops at the first bad record and a checkpoint past it would
    /// make the shard unopenable (H3).
    pub(crate) fn append(&mut self, claims: &[Claim]) -> io::Result<()> {
        let start = self.file.seek(SeekFrom::End(0))?;
        self.dirty = true;
        let written = self.write_records(start, claims);
        if written.is_err() {
            let _ = self.file.set_len(start);
            let _ = self.file.seek(SeekFrom::Start(start));
        }
        written
    }

    /// Write records of `claims` at byte `at`, where the file's cursor is.
    fn write_records(&mut self, mut at: u64, claims: &[Claim]) -> io::Result<()> {
        let mut out = Vec::new();
        let mut nonces = Nonces::new(claims.len());
        for claim in claims {
            let start = at + out.len() as u64;
            self.format.put(claim, start, &mut out, &mut nonces)?;
            if out.len() >= WRITE_BYTES {
                self.file.write_all(&out)?;
                at += out.len() as u64;
                out.clear();
            }
        }
        self.file.write_all(&out)
    }

    pub(crate) fn sync(&mut self) -> io::Result<()> {
        if self.lost {
            return Err(io::Error::other(
                "an earlier fsync of this shard log failed; it has to be written again",
            ));
        }
        if self.dirty {
            self.file.sync_all().inspect_err(|_| self.lost = true)?;
            self.dirty = false;
        }
        if self.dir_behind {
            crate::fsio::sync_parent(&self.path)?;
            self.dir_behind = false;
        }
        Ok(())
    }

    /// Whether [`Self::sync`] can no longer succeed, until
    /// [`Self::replace`] has.
    pub(crate) fn is_lost(&self) -> bool {
        self.lost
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
            self.lost = false;
            let start = self.format.start();
            self.file.set_len(start)?;
            self.file.seek(SeekFrom::Start(start))?;
            return self.sync();
        }
        // A sealed log is a new file, with a key of its own.
        let (format, start) = match &self.format {
            LogFormat::Plain => (LogFormat::Plain, PLAIN_MAGIC.to_vec()),
            _ => LogFormat::fresh(&self.root, &self.path)?,
        };
        let tmp = self.path.with_extension("log.tmp");
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&tmp)?;
        let mut next = Self {
            root: self.root.clone(),
            path: self.path.clone(),
            file,
            format,
            dirty: false,
            dir_behind: true,
            lost: false,
        };
        let swapped = (|| {
            next.file.write_all(&start)?;
            next.write_records(start.len() as u64, claims)?;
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
pub(crate) fn load(
    root: &(impl Root + ?Sized),
    index: u16,
    synced_len: Option<u64>,
) -> io::Result<LoadedLog> {
    let path = shard_path(root, usize::from(index));
    let mut loaded = LoadedLog::default();
    let mut why = "is missing";
    if path.exists() {
        let bytes = std::fs::read(&path)?;
        if bytes.len() as u64 >= start_len(root) {
            let format = LogFormat::of_file(root, &path, &bytes)?;
            let mut at = format.start() as usize;
            loaded.format = Some(format.clone());
            while at < bytes.len() {
                match format.take(&bytes, at) {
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

/// Write the first `len` bytes of the log at `path` again, as a new file,
/// and sync it.
///
/// After a crash a log can hold records that were read back from the
/// system's cache and are not on the disk. An fsync now would do for a
/// process that died, but not where an fsync had failed before it: the
/// kernel then no longer knows that they are missing (D-050-98). The same
/// bytes keep the length an earlier checkpoint relies on.
pub(crate) fn settle(path: &Path, len: u64) -> io::Result<()> {
    let mut bytes = std::fs::read(path)?;
    bytes.truncate(len as usize);
    crate::fsio::write_atomic(path, &bytes)
}

pub(crate) fn truncate(path: &Path, len: u64) -> io::Result<()> {
    if !path.exists() {
        return Ok(());
    }
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_all()
}

/// Replace the log of shard `index` with one that holds `claims`, checked or
/// sealed. Returns its length.
pub(crate) fn rewrite(
    root: &(impl Root + ?Sized),
    index: usize,
    claims: &[Claim],
) -> io::Result<u64> {
    let path = shard_path(root, index);
    let (format, mut out) = LogFormat::fresh(root, &path)?;
    let mut nonces = Nonces::new(claims.len());
    for claim in claims {
        format.put(claim, out.len() as u64, &mut out, &mut nonces)?;
    }
    crate::fsio::write_atomic(&path, &out)?;
    Ok(out.len() as u64)
}

/// Every record of the log `bytes` at `path` that passes its check, and the
/// byte ranges between them that do not.
fn salvage(
    root: &(impl Root + ?Sized),
    path: &Path,
    bytes: &[u8],
) -> io::Result<(Vec<Claim>, Vec<std::ops::Range<u64>>)> {
    let format = match LogFormat::of_file(root, path, bytes) {
        Ok(LogFormat::Plain) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "this shard log has no checksums, so good records cannot be told from bad ones",
            ));
        }
        Ok(format) => format,
        // A sealed log's key comes from its header: nothing opens without.
        Err(_) if root.vault().is_some() => {
            return Ok((Vec::new(), std::iter::once(0..bytes.len() as u64).collect()));
        }
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => return Err(err),
        // The magic itself may be what is damaged.
        Err(_) => LogFormat::Checked,
    };
    let mut at = format.start() as usize;
    let mut claims = Vec::new();
    let mut lost: Vec<std::ops::Range<u64>> = Vec::new();
    while at < bytes.len() {
        if let Ok((claim, len)) = format.take(bytes, at) {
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
pub(crate) fn repair(root: &(impl Root + ?Sized)) -> io::Result<Vec<ShardRepair>> {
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
        if load(root, shard, Some(floor)).is_ok() {
            continue;
        }
        let (claims, mut lost) = salvage(root, &path, &bytes)?;
        if len < floor {
            lost.push(len..floor);
        }
        let damaged_copy = keep_copy(&path)?;
        // Until the checkpoint is replaced, the shorter log is still below
        // its floor, so an open refuses it and this can run again.
        checkpoint.shards[at].1 = rewrite(root, usize::from(shard), &claims)?;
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

    /// A database directory whose new logs are written as `format`.
    fn root(dir: &Path, format: &str) -> DbRoot {
        std::fs::create_dir_all(dir.join("meta")).unwrap();
        match format {
            "plain" => crate::format::ensure_v9(dir).unwrap(),
            "checked" => crate::format::begin_checks(dir).unwrap(),
            _ => {
                let master = crate::encryption::MasterKey::from_bytes([1; 32]);
                let encryption = crate::encryption::Encryption::new(std::sync::Arc::new(master));
                return crate::encryption::create_vault(dir, &encryption).unwrap();
            }
        }
        DbRoot::new(dir, None)
    }

    fn log(root: &DbRoot, count: u128) -> PathBuf {
        let mut log = ShardLog::open(root, 0).unwrap();
        log.append(&(1..=count).map(claim).collect::<Vec<_>>())
            .unwrap();
        shard_path(root, 0)
    }

    #[test]
    fn every_format_reads_back_and_keeps_its_format() {
        for format in ["plain", "checked", "sealed"] {
            let dir = tempfile::tempdir().unwrap();
            let root = root(dir.path(), format);
            log(&root, 5);
            if format == "plain" {
                // What new logs are does not matter for one that exists.
                crate::format::begin_checks(&root).unwrap();
            }
            let mut again = ShardLog::open(&root, 0).unwrap();
            again.append(&[claim(6)]).unwrap();
            let len = again.len().unwrap();
            let loaded = load(&root, 0, Some(len)).unwrap();
            assert_eq!(loaded.claims, (1..=6).map(claim).collect::<Vec<_>>());
            assert_eq!(loaded.end, len);
            let kept = match loaded.format.unwrap() {
                LogFormat::Plain => "plain",
                LogFormat::Checked => "checked",
                LogFormat::Sealed(_) => "sealed",
            };
            assert_eq!(kept, format);
            for claims in [vec![claim(9)], Vec::new()] {
                again.replace(&claims).unwrap();
                again.append(&[claim(10)]).unwrap();
                let loaded = load(&root, 0, Some(again.len().unwrap())).unwrap();
                assert_eq!(loaded.claims, [claims, vec![claim(10)]].concat());
            }
        }
    }

    #[test]
    fn a_log_with_checks_notices_every_flipped_bit() {
        for format in ["checked", "sealed"] {
            let dir = tempfile::tempdir().unwrap();
            let root = root(dir.path(), format);
            let path = log(&root, 3);
            let good = std::fs::read(&path).unwrap();
            for at in 0..good.len() * 8 {
                let mut bad = good.clone();
                bad[at / 8] ^= 1 << (at % 8);
                std::fs::write(&path, &bad).unwrap();
                assert!(
                    load(&root, 0, Some(good.len() as u64)).is_err(),
                    "{format}: bit {at} flipped unnoticed"
                );
            }
        }
    }

    #[test]
    fn salvage_loses_only_the_damaged_record() {
        for (format, start) in [("checked", 8), ("sealed", sealed::HEADER)] {
            let dir = tempfile::tempdir().unwrap();
            let root = root(dir.path(), format);
            let path = log(&root, 5);
            let good = std::fs::read(&path).unwrap();
            let record = (good.len() - start) / 5;
            // Once in the length, once in the claim.
            for into in [1, 60] {
                let mut bad = good.clone();
                bad[start + 2 * record + into] ^= 4;
                let (kept, lost) = salvage(&root, &path, &bad).unwrap();
                assert_eq!(kept, [1, 2, 4, 5].map(claim), "{format}");
                let from = (start + 2 * record) as u64;
                assert_eq!(lost, vec![from..from + record as u64], "{format}");
            }
        }
    }
}
