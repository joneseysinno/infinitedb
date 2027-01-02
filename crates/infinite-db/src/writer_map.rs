//! `meta/writers.bin`: which writer each local session of an import stands
//! for.
//!
//! An import adds its sessions before any claim that needs them is written.
//! With a session for each import (D-050-65) the list grows with the history,
//! so the file is a log and an import writes only its own part (D-050-102).
//! Files from before that are one piece; the first import that adds to one
//! writes it again as a log.
//!
//! ```text
//! "IDWLOG1\0"     or, in an encrypted database, the header of a sealed file
//! record*         [length u32][check of it 4][entries][sum 8]
//! entry           [replica 16][session 4][local session 4]
//! ```

use std::collections::{BTreeMap, HashMap};
use std::fs::OpenOptions;
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::claim_order::ClaimOrder;
use crate::hlc::SessionId;
use crate::replica::{ReplicaId, Writer};
use crate::sealed::{self, FileCipher, FileKind, HEADER, Nonces, RECORD_HEAD, Root};

const LOG: &[u8; 8] = b"IDWLOG1\0";
const SUM: usize = 8;
const ENTRY: usize = 24;
/// The least a disk writes at once. What a crash cut off an append is whole
/// pieces of this, and they read as zeros, or the file ends.
const SECTOR: usize = 512;

/// The older file, one piece.
const WHOLE: &[u8; 4] = b"IDWM";
/// Every writer has one local session.
const VERSION_ONE_EACH: u8 = 1;
/// A writer may have several (D-050-65). Same layout.
const VERSION_SEVERAL: u8 = 2;

/// Which writer each local session minted by an import stands for. A writer
/// has one session per import that brought new claims of it (D-050-65).
#[derive(Debug, Default)]
pub(crate) struct WriterMap {
    /// Oldest first.
    to_local: HashMap<Writer, Vec<SessionId>>,
    to_writer: HashMap<SessionId, Writer>,
    /// The log on the disk, when it can be added to. Without one the next
    /// import writes the file whole.
    log: Option<Log>,
}

#[derive(Debug)]
struct Log {
    /// Where its last record ends.
    len: u64,
    cipher: Option<FileCipher>,
}

fn damaged(path: &Path, what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{} {what}", path.display()),
    )
}

impl WriterMap {
    pub(crate) fn path(root: &(impl Root + ?Sized)) -> PathBuf {
        root.path().join("meta").join("writers.bin")
    }

    /// Whether the file is a log, which has checks of its own.
    pub(crate) fn is_log(bytes: &[u8]) -> bool {
        bytes.starts_with(LOG) || sealed::kind_of(bytes) == Some(FileKind::WriterLog as u8)
    }

    pub(crate) fn load(root: &(impl Root + ?Sized)) -> io::Result<Self> {
        let path = Self::path(root);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(err) => return Err(err),
        };
        if !Self::is_log(&bytes) {
            return Self::read_whole(root, &path);
        }
        let cipher = sealed::cipher(root, &path, FileKind::WriterLog, &bytes)?;
        let mut at = if cipher.is_some() { HEADER } else { LOG.len() };
        let mut map = Self::default();
        while at < bytes.len() {
            let Some((entries, len)) = open_record(cipher.as_ref(), at as u64, &bytes[at..]) else {
                // The sessions of an append that was cut off have no claims:
                // those are written once it has returned.
                if was_cut_off(cipher.as_ref(), at, &bytes) {
                    return Ok(map);
                }
                return Err(damaged(&path, &format!("is damaged at byte {at}")));
            };
            for entry in entries.chunks_exact(ENTRY) {
                map.read_entry(entry, true)
                    .ok_or_else(|| damaged(&path, "names a session twice"))?;
            }
            at += len;
        }
        map.log = Some(Log {
            len: at as u64,
            cipher,
        });
        Ok(map)
    }

    fn read_whole(root: &(impl Root + ?Sized), path: &Path) -> io::Result<Self> {
        let bytes = crate::format::read_state(root, path)?;
        let bad = || damaged(path, "is corrupt");
        if bytes.len() < 13 || &bytes[..4] != WHOLE {
            return Err(bad());
        }
        let version = bytes[4];
        if version != VERSION_ONE_EACH && version != VERSION_SEVERAL {
            return Err(bad());
        }
        let count = u64::from_le_bytes(bytes[5..13].try_into().expect("8")) as usize;
        let body = &bytes[13..];
        if body.len() != count.checked_mul(ENTRY).ok_or_else(bad)? {
            return Err(bad());
        }
        let mut map = Self::default();
        for entry in body.chunks_exact(ENTRY) {
            map.read_entry(entry, version == VERSION_SEVERAL)
                .ok_or_else(bad)?;
        }
        Ok(map)
    }

    fn read_entry(&mut self, entry: &[u8], several: bool) -> Option<()> {
        let writer = Writer {
            replica: ReplicaId(u128::from_le_bytes(entry[..16].try_into().expect("16"))),
            session: SessionId(u32::from_le_bytes(entry[16..20].try_into().expect("4"))),
        };
        let local = SessionId(u32::from_le_bytes(entry[20..24].try_into().expect("4")));
        if self.to_writer.contains_key(&local) || (!several && self.to_local.contains_key(&writer))
        {
            return None;
        }
        self.insert(writer, local);
        Some(())
    }

    /// Add the sessions an import minted, on the disk first.
    pub(crate) fn add(
        &mut self,
        root: &(impl Root + ?Sized),
        landing: &BTreeMap<Writer, SessionId>,
    ) -> io::Result<()> {
        let mut entries = Vec::with_capacity(landing.len() * ENTRY);
        for (writer, local) in landing {
            put_entry(&mut entries, writer, *local);
        }
        // After a failed write nobody knows what the disk has, so the next
        // import writes the file whole.
        self.log = Some(match self.log.take() {
            Some(log) => log.append(&Self::path(root), &entries)?,
            None => self.write(root, &entries)?,
        });
        for (writer, local) in landing {
            self.insert(*writer, *local);
        }
        Ok(())
    }

    /// Write the file whole, with `more` entries at its end.
    fn write(&self, root: &(impl Root + ?Sized), more: &[u8]) -> io::Result<Log> {
        let mut known: Vec<(&SessionId, &Writer)> = self.to_writer.iter().collect();
        // Session ids only grow, so this keeps each writer's oldest first.
        known.sort();
        let mut entries = Vec::with_capacity(known.len() * ENTRY + more.len());
        for (local, writer) in known {
            put_entry(&mut entries, writer, *local);
        }
        entries.extend_from_slice(more);
        let path = Self::path(root);
        let (mut out, cipher) = match sealed::start(root, &path, FileKind::WriterLog)? {
            Some((header, cipher)) => (header.to_vec(), Some(cipher)),
            None => (LOG.to_vec(), None),
        };
        let at = out.len() as u64;
        put_record(cipher.as_ref(), at, &entries, &mut out)?;
        crate::fsio::write_atomic(&path, &out)?;
        Ok(Log {
            len: out.len() as u64,
            cipher,
        })
    }

    /// Write the map of `old` into `new`. Returns whether it reads back the
    /// same.
    pub(crate) fn copy(old: &impl Root, new: &impl Root) -> io::Result<bool> {
        let map = Self::load(old)?;
        map.write(new, &[])?;
        let copy = Self::load(new)?;
        Ok(copy.to_writer == map.to_writer && copy.to_local == map.to_local)
    }

    /// The local sessions imports minted for `writer`, oldest first.
    pub(crate) fn locals(&self, writer: &Writer) -> &[SessionId] {
        self.to_local.get(writer).map_or(&[], Vec::as_slice)
    }

    pub(crate) fn writer(&self, local: SessionId) -> Option<Writer> {
        self.to_writer.get(&local).copied()
    }

    /// The order of the claims of a ledger with these writers.
    pub(crate) fn order(&self, here: Option<ReplicaId>) -> ClaimOrder {
        let imported = self.to_writer.iter();
        ClaimOrder::new(here, imported.map(|(local, writer)| (*local, *writer)))
    }

    fn insert(&mut self, writer: Writer, local: SessionId) {
        self.to_local.entry(writer).or_default().push(local);
        self.to_writer.insert(local, writer);
    }
}

impl Log {
    fn append(self, path: &Path, entries: &[u8]) -> io::Result<Self> {
        let mut file = OpenOptions::new().write(true).open(path)?;
        if file.metadata()?.len() != self.len {
            return Err(damaged(path, "was changed by something else"));
        }
        let mut out = Vec::new();
        put_record(self.cipher.as_ref(), self.len, entries, &mut out)?;
        file.seek(SeekFrom::Start(self.len))?;
        file.write_all(&out)?;
        file.sync_all()?;
        Ok(Self {
            len: self.len + out.len() as u64,
            ..self
        })
    }
}

fn put_entry(out: &mut Vec<u8>, writer: &Writer, local: SessionId) {
    out.extend_from_slice(&writer.replica.0.to_le_bytes());
    out.extend_from_slice(&writer.session.0.to_le_bytes());
    out.extend_from_slice(&local.0.to_le_bytes());
}

/// The start of the hash of `bytes` at byte `at` of the file.
fn sum<const N: usize>(at: u64, bytes: &[u8]) -> [u8; N] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&at.to_le_bytes());
    hasher.update(bytes);
    *hasher
        .finalize()
        .as_bytes()
        .first_chunk()
        .expect("32 bytes")
}

fn put_record(
    cipher: Option<&FileCipher>,
    at: u64,
    entries: &[u8],
    out: &mut Vec<u8>,
) -> io::Result<()> {
    if let Some(cipher) = cipher {
        return cipher.seal_record(at, entries, out, &mut Nonces::new(1));
    }
    let len = u32::try_from(entries.len() + SUM)
        .map_err(|_| io::Error::other("a list of writers exceeds u32"))?
        .to_le_bytes();
    out.extend_from_slice(&len);
    out.extend_from_slice(&sum::<4>(at, &len));
    out.extend_from_slice(entries);
    out.extend_from_slice(&sum::<SUM>(at, entries));
    Ok(())
}

/// The length of what follows the head of the record at the start of `bytes`,
/// when that is the head of one.
fn body_len(cipher: Option<&FileCipher>, at: u64, bytes: &[u8]) -> Option<usize> {
    let head: &[u8; RECORD_HEAD] = bytes.first_chunk()?;
    if let Some(cipher) = cipher {
        return cipher.record_len(at, head);
    }
    let (len, check) = head.split_at(4);
    let len: [u8; 4] = len.try_into().expect("4 bytes");
    (sum::<4>(at, &len) == check).then(|| u32::from_le_bytes(len) as usize)
}

/// The entries of the record at the start of `bytes`, and its length.
fn open_record(cipher: Option<&FileCipher>, at: u64, bytes: &[u8]) -> Option<(Vec<u8>, usize)> {
    let end = body_len(cipher, at, bytes)?.checked_add(RECORD_HEAD)?;
    let entries = match cipher {
        Some(cipher) => cipher.open_record(at, bytes).ok()?.0,
        None => {
            let (entries, found) = bytes.get(RECORD_HEAD..end)?.split_last_chunk::<SUM>()?;
            if sum::<SUM>(at, entries) != *found {
                return None;
            }
            entries.to_vec()
        }
    };
    (entries.len() % ENTRY == 0).then_some((entries, end))
}

/// Whether what does not read from byte `at` on is an append that a crash
/// cut off, and not damage to a record that was whole.
fn was_cut_off(cipher: Option<&FileCipher>, at: usize, bytes: &[u8]) -> bool {
    let tail = &bytes[at..];
    let is_short = tail.len() < RECORD_HEAD
        || body_len(cipher, at as u64, tail).is_some_and(|len| len > tail.len() - RECORD_HEAD);
    let first = (SECTOR - at % SECTOR).min(tail.len());
    let mut sectors = std::iter::once(&tail[..first]).chain(tail[first..].chunks(SECTOR));
    let is_missing = sectors.any(|sector| sector.iter().all(|byte| *byte == 0));
    // Only the last append can be cut off: each waits for the disk.
    (is_short || is_missing)
        && (at + 1..bytes.len())
            .all(|later| open_record(cipher, later as u64, &bytes[later..]).is_none())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn writer(session: u32) -> Writer {
        Writer {
            replica: ReplicaId(7),
            session: SessionId(session),
        }
    }

    fn add(map: &mut WriterMap, root: &Path, session: u32, local: u32) {
        map.add(root, &BTreeMap::from([(writer(session), SessionId(local))]))
            .unwrap();
    }

    fn sample(root: &Path) -> WriterMap {
        let mut map = WriterMap::load(root).unwrap();
        for local in 10..40 {
            add(&mut map, root, local % 3, local);
        }
        map
    }

    #[test]
    fn an_import_adds_only_its_own_part() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut map = sample(root);
        let before = std::fs::read(WriterMap::path(root)).unwrap();
        add(&mut map, root, 1, 99);
        let after = std::fs::read(WriterMap::path(root)).unwrap();
        assert!(after.starts_with(&before));
        assert_eq!(after.len() - before.len(), RECORD_HEAD + ENTRY + SUM);
        let read = WriterMap::load(root).unwrap();
        assert_eq!(read.to_writer, map.to_writer);
        assert_eq!(read.to_local, map.to_local);
        assert_eq!(read.locals(&writer(1)).last(), Some(&SessionId(99)));
    }

    #[test]
    fn a_file_from_before_becomes_a_log() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir(root.join("meta")).unwrap();
        let mut old = WHOLE.to_vec();
        old.push(VERSION_SEVERAL);
        old.extend_from_slice(&2u64.to_le_bytes());
        put_entry(&mut old, &writer(4), SessionId(10));
        put_entry(&mut old, &writer(4), SessionId(12));
        std::fs::write(WriterMap::path(root), &old).unwrap();
        let mut map = WriterMap::load(root).unwrap();
        add(&mut map, root, 4, 15);
        assert!(WriterMap::is_log(
            &std::fs::read(WriterMap::path(root)).unwrap()
        ));
        let read = WriterMap::load(root).unwrap();
        assert_eq!(
            read.locals(&writer(4)),
            [SessionId(10), SessionId(12), SessionId(15)]
        );
    }

    #[test]
    fn an_append_cut_off_anywhere_is_left_out_and_damage_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let path = WriterMap::path(root);
        let map = sample(root);
        let whole = std::fs::read(&path).unwrap();
        let last = whole.len() - (RECORD_HEAD + ENTRY + SUM);
        for cut in last..whole.len() {
            // The file ends there, or its length came to the disk and the
            // bytes did not.
            std::fs::write(&path, &whole[..cut]).unwrap();
            let mut read = WriterMap::load(root).unwrap();
            assert_eq!(read.to_writer.len(), map.to_writer.len() - 1, "{cut}");
            add(&mut read, root, 1, 77);
            let again = WriterMap::load(root).unwrap();
            assert_eq!(again.to_writer, read.to_writer);
            assert!(again.log.is_some());
        }
        let mut zeros = whole.clone();
        zeros[last..].fill(0);
        std::fs::write(&path, &zeros).unwrap();
        let read = WriterMap::load(root).unwrap();
        assert_eq!(read.to_writer.len(), map.to_writer.len() - 1);

        for at in 0..whole.len() {
            let mut bad = whole.clone();
            bad[at] ^= 1;
            std::fs::write(&path, &bad).unwrap();
            assert!(WriterMap::load(root).is_err(), "byte {at}");
        }
        zeros.copy_from_slice(&whole);
        zeros[LOG.len()..SECTOR].fill(0);
        std::fs::write(&path, &zeros).unwrap();
        assert!(
            WriterMap::load(root).is_err(),
            "a lost sector in the middle"
        );
    }

    #[test]
    fn after_a_failed_append_the_file_is_written_whole() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let path = WriterMap::path(root);
        let mut map = sample(root);
        let mut more = std::fs::read(&path).unwrap();
        more.push(0);
        std::fs::write(&path, &more).unwrap();
        let landing = BTreeMap::from([(writer(1), SessionId(50))]);
        assert!(map.add(root, &landing).is_err());
        assert!(map.writer(SessionId(50)).is_none());
        map.add(root, &landing).unwrap();
        assert_eq!(WriterMap::load(root).unwrap().to_writer, map.to_writer);
    }
}
