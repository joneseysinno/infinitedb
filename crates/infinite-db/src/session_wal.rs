//! Per-session write-ahead log (`sessions/{session_id}.wal`).
//!
//! Frame layout matches 0.4.1: magic, a committed-length header, then
//! length + payload + blake3. Payloads are claim bytes or an intent
//! checkpoint. Hilbert `WalEntry` values are not stored.
//!
//! Append encodes into an in-memory batch. `sync_group` writes that batch
//! once, writes the committed-length header, and fsyncs once. Replay reads
//! only up to the committed length, so a crash between append and
//! `sync_group` loses the tail.
//!
//! `sync_group` writes frames and header and fsyncs once, so after a power
//! loss the header can name bytes that never reached the disk. Recovery
//! reads frames in order and stops at the first one that is incomplete, runs
//! past the committed length, or fails its checksum (D-050-32). Frames
//! before it were fsynced by earlier groups; only the group in flight, which
//! no caller saw succeed, is lost. The live strict reader still treats a bad
//! frame as corruption.
//!
//! Creating a new log writes the header without an fsync; the first
//! `sync_group` is the durability barrier and also syncs the `sessions/`
//! directory entry. A log shorter than its header was never synced and
//! reads as empty. On Windows a write-through
//! handle made session open and close pay an extra flush, so the WAL uses
//! one `sync_all` instead.

use std::fs::{self, File};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::claim::Claim;
use crate::claim_codec::{decode_claim, encode_claim};
use crate::hlc::{HlcStamp, SessionId};
use crate::ids::RevisionId;
use crate::intent::{IntentCheckpoint, IntentOperationKind};
use crate::lock_audit::{LockSite, note_lock};

const MAGIC: &[u8; 8] = b"IDB_SWAL";
pub const HEADER_LEN: u64 = (MAGIC.len() + 8) as u64;

const TAG_CLAIM: u8 = 1;
const TAG_INTENT: u8 = 2;

/// Fail the next [`SessionWalWriter::sync_group`] once, when armed.
#[doc(hidden)]
pub static TEST_FAIL_SESSION_WAL_SYNC: AtomicBool = AtomicBool::new(false);
#[doc(hidden)]
pub static TEST_FAIL_SESSION_WAL_SYNC_ARMED: AtomicBool = AtomicBool::new(false);
/// Fail after the pending bytes and header are written, just before `sync_all`.
#[doc(hidden)]
pub static TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE: AtomicBool = AtomicBool::new(false);
#[doc(hidden)]
pub static TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE_ARMED: AtomicBool = AtomicBool::new(false);
/// Fail the rollback that follows a failed sync, poisoning the writer.
#[doc(hidden)]
pub static TEST_FAIL_SESSION_WAL_ROLLBACK: AtomicBool = AtomicBool::new(false);
#[doc(hidden)]
pub static TEST_FAIL_SESSION_WAL_ROLLBACK_ARMED: AtomicBool = AtomicBool::new(false);
/// `sync_all` calls on session WAL writers. Test-only.
#[doc(hidden)]
pub static TEST_WAL_FSYNC_COUNT: AtomicU64 = AtomicU64::new(0);

fn note_wal_fsync() {
    TEST_WAL_FSYNC_COUNT.fetch_add(1, Ordering::SeqCst);
}

/// In-memory pending batch position. [`SessionWalWriter::rollback_to`] drops
/// frames appended after the mark, typically just the intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingMark {
    pub(crate) pending_len: usize,
    pub(crate) pending_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionWalFrame {
    Claim(Claim),
    Intent(IntentCheckpoint),
}

pub struct SessionWalWriter {
    session: SessionId,
    path: PathBuf,
    file: File,
    committed_len: u64,
    pending_bytes: u64,
    pending: Vec<u8>,
    poisoned: bool,
    /// Bytes known to be on disk. Below `committed_len` only while a
    /// durability window (D-050-52) has written a group it has not synced.
    synced_len: u64,
    /// The log was created and its directory entry is not durable yet.
    dir_unsynced: bool,
}

impl SessionWalWriter {
    pub fn open(root: &Path, session: SessionId) -> io::Result<Self> {
        let dir = root.join("sessions");
        crate::fsio::create_dir_all(&dir)?;
        let path = dir.join(format!("{}.wal", session.0));
        Self::open_at_path(session, path)
    }

    fn open_at_path(session: SessionId, path: PathBuf) -> io::Result<Self> {
        let (mut file, created) = crate::fsio::open_or_create(&path)?;
        let mut dir_unsynced = false;
        let committed_len = if path.metadata()?.len() < HEADER_LEN {
            // No fsync here: the first group's fsync is the barrier, and it
            // syncs the directory entry too (`dir_unsynced`). A crash before
            // that leaves a short or empty file, which recovery reads as an
            // empty log. A session per command used to pay two fsyncs here.
            file.set_len(0)?;
            file.write_all(MAGIC)?;
            file.write_all(&HEADER_LEN.to_le_bytes())?;
            dir_unsynced = created;
            HEADER_LEN
        } else {
            read_header(&mut file, &path)?
        };
        file.seek(SeekFrom::End(0))?;
        Ok(Self {
            session,
            path,
            file,
            committed_len,
            pending_bytes: 0,
            pending: Vec::new(),
            poisoned: false,
            // A header-only log reads like a missing one, so the unsynced
            // header holds nothing to wait for.
            synced_len: committed_len,
            dir_unsynced,
        })
    }

    /// `sync_all`, then make a new log's directory entry durable once, so
    /// a commit never outlives the file that holds it.
    fn sync_file(&mut self) -> io::Result<()> {
        note_wal_fsync();
        self.file.sync_all()?;
        if self.dir_unsynced {
            crate::fsio::sync_parent(&self.path)?;
            self.dir_unsynced = false;
        }
        Ok(())
    }

    fn check_poison(&self) -> io::Result<()> {
        if self.poisoned {
            Err(io::Error::other(
                "session WAL poisoned after failed sync; open a new session",
            ))
        } else {
            Ok(())
        }
    }

    pub fn mark(&self) -> PendingMark {
        PendingMark {
            pending_len: self.pending.len(),
            pending_bytes: self.pending_bytes,
        }
    }

    pub fn rollback_to(&mut self, mark: PendingMark) {
        self.pending.truncate(mark.pending_len);
        self.pending_bytes = mark.pending_bytes;
    }

    pub fn session(&self) -> SessionId {
        self.session
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn committed_bytes(&self) -> u64 {
        self.committed_len
    }

    pub fn append_claim(&mut self, claim: &Claim) -> io::Result<usize> {
        note_lock(LockSite::SessionWal);
        let mut payload = Vec::with_capacity(1 + 64);
        payload.push(TAG_CLAIM);
        payload.extend_from_slice(&encode_claim(claim));
        self.append_payload(&payload)
    }

    pub fn append_intent(&mut self, checkpoint: &IntentCheckpoint) -> io::Result<usize> {
        note_lock(LockSite::SessionWal);
        self.append_payload(&encode_intent(checkpoint))
    }

    fn append_payload(&mut self, payload: &[u8]) -> io::Result<usize> {
        self.check_poison()?;
        let len = payload.len() as u64;
        let checksum = blake3::hash(payload);
        self.pending.extend_from_slice(&len.to_le_bytes());
        self.pending.extend_from_slice(payload);
        self.pending.extend_from_slice(checksum.as_bytes());
        let added = 8 + payload.len() + 32;
        self.pending_bytes = self.pending_bytes.saturating_add(added as u64);
        Ok(added)
    }

    /// Write the pending batch, publish the durable length, and fsync once.
    /// On failure the file, header, `pending`, and `committed_len` stay as
    /// they were before the call, unless rollback itself fails and poisons
    /// the writer.
    pub fn sync_group(&mut self) -> io::Result<()> {
        self.check_poison()?;
        if TEST_FAIL_SESSION_WAL_SYNC_ARMED.load(Ordering::SeqCst)
            && TEST_FAIL_SESSION_WAL_SYNC.swap(false, Ordering::SeqCst)
        {
            return Err(io::Error::other("injected session wal fsync failure"));
        }
        let start_len = self.committed_len;
        let write_result = self.write_pending_and_header(start_len);
        match write_result {
            Ok(()) => {
                self.committed_len = start_len.saturating_add(self.pending_bytes);
                self.synced_len = self.committed_len;
                self.pending.clear();
                self.pending_bytes = 0;
                self.file.seek(SeekFrom::End(0))?;
                Ok(())
            }
            Err(err) => {
                if let Err(_rollback) = self.rollback_failed_sync(start_len) {
                    self.poisoned = true;
                }
                Err(err)
            }
        }
    }

    /// Write the pending batch and header without an fsync (D-050-52).
    ///
    /// The group is committed in memory at once; [`Self::sync_written`]
    /// makes it durable later. Recovery keeps only what a durability cut
    /// names, so a crash before that sync loses the group whole.
    pub fn write_group(&mut self) -> io::Result<()> {
        self.check_poison()?;
        let start_len = self.committed_len;
        let result = (|| {
            self.file.seek(SeekFrom::End(0))?;
            if !self.pending.is_empty() {
                self.file.write_all(&self.pending)?;
            }
            let new_len = start_len.saturating_add(self.pending_bytes);
            self.file.seek(SeekFrom::Start(MAGIC.len() as u64))?;
            self.file.write_all(&new_len.to_le_bytes())?;
            self.file.seek(SeekFrom::End(0))?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                self.committed_len = start_len.saturating_add(self.pending_bytes);
                self.pending.clear();
                self.pending_bytes = 0;
                Ok(())
            }
            Err(err) => {
                if let Err(_rollback) = self.rollback_failed_sync(start_len) {
                    self.poisoned = true;
                }
                Err(err)
            }
        }
    }

    /// Fsync groups [`Self::write_group`] wrote. A failure poisons the
    /// writer: the kernel may have dropped those pages, so no later group
    /// may claim to follow them.
    pub fn sync_written(&mut self) -> io::Result<()> {
        if self.synced_len >= self.committed_len {
            return Ok(());
        }
        if let Err(err) = self.sync_file() {
            self.poisoned = true;
            return Err(err);
        }
        self.synced_len = self.committed_len;
        Ok(())
    }

    /// Whether a written group still waits for its fsync.
    pub fn has_unsynced(&self) -> bool {
        self.synced_len < self.committed_len
    }

    fn write_pending_and_header(&mut self, start_len: u64) -> io::Result<()> {
        self.file.seek(SeekFrom::End(0))?;
        if !self.pending.is_empty() {
            self.file.write_all(&self.pending)?;
        }
        let new_len = start_len.saturating_add(self.pending_bytes);
        self.file.seek(SeekFrom::Start(MAGIC.len() as u64))?;
        self.file.write_all(&new_len.to_le_bytes())?;
        if TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE_ARMED.load(Ordering::SeqCst)
            && TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE.swap(false, Ordering::SeqCst)
        {
            return Err(io::Error::other(
                "injected session wal fsync failure after write",
            ));
        }
        self.sync_file()?;
        Ok(())
    }

    fn rollback_failed_sync(&mut self, start_len: u64) -> io::Result<()> {
        if TEST_FAIL_SESSION_WAL_ROLLBACK_ARMED.load(Ordering::SeqCst)
            && TEST_FAIL_SESSION_WAL_ROLLBACK.swap(false, Ordering::SeqCst)
        {
            return Err(io::Error::other("injected session wal rollback failure"));
        }
        self.file.set_len(start_len)?;
        self.file.seek(SeekFrom::Start(MAGIC.len() as u64))?;
        self.file.write_all(&start_len.to_le_bytes())?;
        self.sync_file()?;
        self.synced_len = start_len;
        self.file.seek(SeekFrom::End(0))?;
        Ok(())
    }

    /// Drop an uncommitted tail and publish `len` as the durable boundary.
    ///
    /// Clears `pending`. Recovery, `Required` `truncate_committed_wal`, and
    /// `truncate_uncommitted` / `discard` use this because they mean to drop
    /// the in-memory batch as well as the file tail.
    pub fn truncate_to(&mut self, len: u64) -> io::Result<()> {
        self.pending.clear();
        self.file.set_len(len)?;
        self.committed_len = len;
        self.pending_bytes = 0;
        self.write_committed_len_header()?;
        self.file.seek(SeekFrom::End(0))?;
        Ok(())
    }

    /// Truncate the file to the header after a checkpoint, keeping the
    /// in-memory pending batch. Append no longer touches the file, so bytes
    /// past the header are committed frames the checkpoint already copied
    /// onto shards.
    pub fn truncate_committed_keep_pending(&mut self) -> io::Result<()> {
        self.file.set_len(HEADER_LEN)?;
        self.committed_len = HEADER_LEN;
        self.write_committed_len_header()?;
        self.file.seek(SeekFrom::End(0))?;
        Ok(())
    }

    /// Drop bytes past the last successful sync. Committed frames stay.
    /// Clears `pending`.
    pub fn truncate_uncommitted(&mut self) -> io::Result<()> {
        let len = self.committed_len;
        self.truncate_to(len)
    }

    fn write_committed_len_header(&mut self) -> io::Result<()> {
        self.file.seek(SeekFrom::Start(MAGIC.len() as u64))?;
        self.file.write_all(&self.committed_len.to_le_bytes())?;
        self.sync_file()?;
        self.synced_len = self.committed_len;
        self.file.seek(SeekFrom::End(0))?;
        Ok(())
    }
}

pub struct SessionWalReader {
    session: SessionId,
    path: PathBuf,
}

impl SessionWalReader {
    pub fn open(root: &Path, session: SessionId) -> io::Result<Self> {
        let path = root.join("sessions").join(format!("{}.wal", session.0));
        Ok(Self { session, path })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn session(&self) -> SessionId {
        self.session
    }

    pub fn read_committed_claims(&self) -> io::Result<Vec<Claim>> {
        Ok(self
            .read_committed_frames()?
            .into_iter()
            .filter_map(|frame| match frame {
                SessionWalFrame::Claim(claim) => Some(claim),
                SessionWalFrame::Intent(_) => None,
            })
            .collect())
    }

    pub fn read_committed_frames(&self) -> io::Result<Vec<SessionWalFrame>> {
        let recovered = self.read_recoverable_frames()?;
        match recovered.torn {
            None => Ok(recovered.frames),
            Some(torn) => Err(io::Error::new(io::ErrorKind::InvalidData, torn.reason)),
        }
    }

    /// The frames up to the first torn one, and where it was (H4). A bad
    /// magic or an I/O error is still an error.
    pub fn read_recoverable_frames(&self) -> io::Result<RecoveredFrames> {
        match self.cursor()? {
            Some(cursor) => read_frames(cursor),
            None => Ok(RecoveredFrames::default()),
        }
    }

    fn cursor(&self) -> io::Result<Option<FrameCursor>> {
        if !self.path.exists() {
            return Ok(None);
        }
        let mut file = File::open(&self.path)?;
        if file.metadata()?.len() < HEADER_LEN {
            // Created and never synced (see `open_at_path`): no frame of it
            // was ever reported durable.
            return Ok(None);
        }
        let durable_len = read_header(&mut file, &self.path)?;
        FrameCursor::new(file, durable_len).map(Some)
    }
}

/// Cut a session log back to `len` bytes, if it is longer (D-050-52).
///
/// Recovery uses this to drop groups a durability window wrote after the
/// last durability cut, before it reads any frame.
pub fn cut_session_wal(root: &Path, session: SessionId, len: u64) -> io::Result<bool> {
    let path = root.join("sessions").join(format!("{}.wal", session.0));
    let Ok(meta) = path.metadata() else {
        return Ok(false);
    };
    let len = len.max(HEADER_LEN);
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)?;
    let header = if meta.len() >= HEADER_LEN {
        read_header(&mut file, &path).ok()
    } else {
        None
    };
    if meta.len() <= len && header.is_some_and(|header| header <= len) {
        return Ok(false);
    }
    file.set_len(len.min(meta.len().max(HEADER_LEN)))?;
    let kept = len.min(meta.len().max(HEADER_LEN));
    file.seek(SeekFrom::Start(0))?;
    file.write_all(MAGIC)?;
    file.write_all(&kept.to_le_bytes())?;
    file.sync_all()?;
    Ok(true)
}

pub fn list_session_wal_ids(root: &Path) -> io::Result<Vec<SessionId>> {
    let dir = root.join("sessions");
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let text = name.to_string_lossy();
        if let Some(stem) = text.strip_suffix(".wal") {
            if let Ok(id) = stem.parse::<u32>() {
                ids.push(SessionId(id));
            }
        }
    }
    ids.sort_by_key(|session| session.0);
    Ok(ids)
}

fn read_header(file: &mut File, path: &Path) -> io::Result<u64> {
    file.seek(SeekFrom::Start(0))?;
    let mut magic = [0u8; 8];
    file.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("session wal magic mismatch at {}", path.display()),
        ));
    }
    let mut len_buf = [0u8; 8];
    file.read_exact(&mut len_buf)?;
    Ok(u64::from_le_bytes(len_buf))
}

/// Frames read from a session WAL, up to the first torn one.
#[derive(Debug, Default)]
pub struct RecoveredFrames {
    pub frames: Vec<SessionWalFrame>,
    pub torn: Option<TornFrame>,
}

/// Where a session WAL stopped being readable, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TornFrame {
    pub offset: u64,
    pub reason: String,
}

const FRAME_OVERHEAD: u64 = 8 + 32;

/// Reads the committed part of a session log a frame at a time.
struct FrameCursor {
    file: BufReader<File>,
    /// Where the committed part ends.
    end: u64,
    /// The file may be shorter than that.
    file_len: u64,
    pos: u64,
}

impl FrameCursor {
    fn new(mut file: File, end: u64) -> io::Result<Self> {
        let file_len = file.metadata()?.len();
        file.seek(SeekFrom::Start(HEADER_LEN))?;
        Ok(Self {
            file: BufReader::new(file),
            end,
            file_len,
            pos: HEADER_LEN,
        })
    }

    /// The next frame, `None` at the end, or where the log is torn.
    fn next(&mut self) -> io::Result<Result<Option<SessionWalFrame>, TornFrame>> {
        if self.pos >= self.end {
            return Ok(Ok(None));
        }
        let end = self.end.min(self.file_len);
        if self.pos + FRAME_OVERHEAD > end {
            return Ok(Err(self.torn("session wal frame is incomplete")));
        }
        let mut len_buf = [0u8; 8];
        self.file.read_exact(&mut len_buf)?;
        let len = u64::from_le_bytes(len_buf);
        // Bound the length by the bytes left before allocating for it: a
        // torn header can hold any value.
        if len > end - self.pos - FRAME_OVERHEAD {
            return Ok(Err(
                self.torn("session wal frame runs past the committed length")
            ));
        }
        let mut payload = vec![0u8; len as usize];
        let mut checksum = [0u8; 32];
        self.file.read_exact(&mut payload)?;
        self.file.read_exact(&mut checksum)?;
        if blake3::hash(&payload).as_bytes() != &checksum {
            return Ok(Err(self.torn("session wal frame checksum mismatch")));
        }
        // A frame whose checksum holds but does not decode is not torn:
        // it is data this version cannot read.
        let frame = decode_payload(&payload)?;
        self.pos += FRAME_OVERHEAD + len;
        Ok(Ok(Some(frame)))
    }

    fn torn(&self, reason: &str) -> TornFrame {
        TornFrame {
            offset: self.pos,
            reason: reason.to_string(),
        }
    }
}

fn read_frames(mut cursor: FrameCursor) -> io::Result<RecoveredFrames> {
    let mut out = RecoveredFrames::default();
    loop {
        match cursor.next()? {
            Ok(Some(frame)) => out.frames.push(frame),
            Ok(None) => return Ok(out),
            Err(torn) => {
                out.torn = Some(torn);
                return Ok(out);
            }
        }
    }
}

/// Reads a finished log to its end, some of it at a time, to learn whether
/// it can be deleted.
pub(crate) struct LogCheck {
    /// `None` when there is no log, or one without a frame.
    cursor: Option<FrameCursor>,
    committed: bool,
}

impl LogCheck {
    pub(crate) fn open(root: &Path, session: SessionId) -> io::Result<Self> {
        let reader = SessionWalReader::open(root, session)?;
        Ok(Self {
            cursor: reader.cursor()?,
            committed: true,
        })
    }

    /// Read on, and take what was read off `budget`. At the end, whether
    /// every claim in the log is followed by a commit. `None` when the budget
    /// ran out first. A log that cannot be read is an error.
    pub(crate) fn read(&mut self, budget: &mut u64) -> io::Result<Option<bool>> {
        let Some(cursor) = &mut self.cursor else {
            return Ok(Some(true));
        };
        while *budget > 0 {
            let start = cursor.pos;
            match cursor.next()? {
                Ok(Some(frame)) => {
                    self.committed = matches!(frame, SessionWalFrame::Intent(_));
                }
                Ok(None) => return Ok(Some(self.committed)),
                Err(torn) => return Err(io::Error::new(io::ErrorKind::InvalidData, torn.reason)),
            }
            *budget = budget.saturating_sub(cursor.pos - start);
        }
        Ok(None)
    }
}

fn encode_intent(checkpoint: &IntentCheckpoint) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 32 + 1 + 4 + 8);
    out.push(TAG_INTENT);
    out.extend_from_slice(&checkpoint.first_revision.stamp().pack().to_le_bytes());
    out.extend_from_slice(&checkpoint.last_revision.stamp().pack().to_le_bytes());
    match checkpoint.kind {
        IntentOperationKind::General => out.push(1),
        IntentOperationKind::Insert => out.push(2),
        IntentOperationKind::HypergraphWrite => out.push(3),
        IntentOperationKind::Custom(id) => {
            out.push(4);
            out.extend_from_slice(&id.to_le_bytes());
        }
    }
    out.extend_from_slice(&checkpoint.commit_seq.to_le_bytes());
    out
}

fn decode_payload(payload: &[u8]) -> io::Result<SessionWalFrame> {
    let (tag, rest) = payload
        .split_first()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "empty session wal payload"))?;
    match *tag {
        TAG_CLAIM => {
            let claim = decode_claim(rest)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            Ok(SessionWalFrame::Claim(claim))
        }
        TAG_INTENT => decode_intent(rest),
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown session wal tag {other}"),
        )),
    }
}

fn decode_intent(bytes: &[u8]) -> io::Result<SessionWalFrame> {
    if bytes.len() < 33 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "truncated intent checkpoint",
        ));
    }
    let first = RevisionId::from_stamp(HlcStamp::unpack(u128::from_le_bytes(
        bytes[0..16].try_into().unwrap(),
    )));
    let last = RevisionId::from_stamp(HlcStamp::unpack(u128::from_le_bytes(
        bytes[16..32].try_into().unwrap(),
    )));
    let (kind, rest) = match bytes[32] {
        1 => (IntentOperationKind::General, &bytes[33..]),
        2 => (IntentOperationKind::Insert, &bytes[33..]),
        3 => (IntentOperationKind::HypergraphWrite, &bytes[33..]),
        4 => {
            if bytes.len() < 37 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "truncated custom intent kind",
                ));
            }
            (
                IntentOperationKind::Custom(u32::from_le_bytes(bytes[33..37].try_into().unwrap())),
                &bytes[37..],
            )
        }
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown intent kind {other}"),
            ));
        }
    };
    let commit_seq = if rest.len() >= 8 {
        u64::from_le_bytes(rest[..8].try_into().unwrap())
    } else {
        0
    };
    Ok(SessionWalFrame::Intent(
        IntentCheckpoint::new(first, last, kind).with_commit_seq(commit_seq),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{NodeId, SpaceId};
    use crate::kind::Kind;

    fn sample(session: u32, seq: u32) -> Claim {
        Claim::new(
            NodeId::from_raw(1),
            RevisionId::from_stamp(HlcStamp {
                physical_ms: 1,
                logical: 0,
                session,
                sequence: seq,
            }),
            SpaceId(1),
            Kind::new("member"),
        )
        .with_payload(vec![9])
    }

    #[test]
    fn roundtrip_committed_frames() {
        let dir = tempfile::tempdir().unwrap();
        let sid = SessionId(3);
        let mut wal = SessionWalWriter::open(dir.path(), sid).unwrap();
        wal.append_claim(&sample(3, 1)).unwrap();
        wal.sync_group().unwrap();
        let claims = SessionWalReader::open(dir.path(), sid)
            .unwrap()
            .read_committed_claims()
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].revision().session(), sid.0);
        assert_eq!(claims[0].payload(), &[9]);
    }

    #[test]
    fn uncommitted_frames_are_not_replayed() {
        let dir = tempfile::tempdir().unwrap();
        let sid = SessionId(4);
        let mut wal = SessionWalWriter::open(dir.path(), sid).unwrap();
        wal.append_claim(&sample(4, 1)).unwrap();
        let claims = SessionWalReader::open(dir.path(), sid)
            .unwrap()
            .read_committed_claims()
            .unwrap();
        assert!(claims.is_empty());
    }

    #[test]
    fn failed_sync_truncates_the_uncommitted_tail() {
        let dir = tempfile::tempdir().unwrap();
        let sid = SessionId(5);
        let mut wal = SessionWalWriter::open(dir.path(), sid).unwrap();
        let durable = wal.committed_bytes();
        wal.append_claim(&sample(5, 1)).unwrap();
        TEST_FAIL_SESSION_WAL_SYNC_ARMED.store(true, Ordering::SeqCst);
        TEST_FAIL_SESSION_WAL_SYNC.store(true, Ordering::SeqCst);
        assert!(wal.sync_group().is_err());
        TEST_FAIL_SESSION_WAL_SYNC_ARMED.store(false, Ordering::SeqCst);
        wal.truncate_to(durable).unwrap();
        assert!(
            SessionWalReader::open(dir.path(), sid)
                .unwrap()
                .read_committed_claims()
                .unwrap()
                .is_empty()
        );
    }

    /// Reads a log a few bytes at a time: how it ends, and in how many parts.
    fn check_in_parts(root: &Path, session: SessionId) -> io::Result<(bool, usize)> {
        let mut check = LogCheck::open(root, session)?;
        let mut parts = 1;
        loop {
            if let Some(committed) = check.read(&mut 200)? {
                return Ok((committed, parts));
            }
            parts += 1;
        }
    }

    #[test]
    fn a_log_read_in_parts_says_how_it_ends_and_if_it_is_damaged() {
        let dir = tempfile::tempdir().unwrap();
        let sid = SessionId(7);
        assert_eq!(check_in_parts(dir.path(), sid).unwrap(), (true, 1));
        let mut wal = SessionWalWriter::open(dir.path(), sid).unwrap();
        for seq in 1..=50 {
            wal.append_claim(&sample(7, seq)).unwrap();
        }
        let intent = IntentCheckpoint::new(
            RevisionId::legacy(1),
            RevisionId::legacy(50),
            IntentOperationKind::Insert,
        );
        wal.append_intent(&intent).unwrap();
        wal.sync_group().unwrap();
        let (committed, parts) = check_in_parts(dir.path(), sid).unwrap();
        assert!(committed && parts > 10, "{committed} in {parts}");

        wal.append_claim(&sample(7, 51)).unwrap();
        wal.sync_group().unwrap();
        assert!(!check_in_parts(dir.path(), sid).unwrap().0);

        let path = wal.path().to_path_buf();
        drop(wal);
        let mut bytes = fs::read(&path).unwrap();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert!(check_in_parts(dir.path(), sid).is_err());
    }

    #[test]
    fn intent_checkpoint_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let sid = SessionId(6);
        let mut wal = SessionWalWriter::open(dir.path(), sid).unwrap();
        let checkpoint = IntentCheckpoint::new(
            RevisionId::legacy(1),
            RevisionId::legacy(2),
            IntentOperationKind::Insert,
        )
        .with_commit_seq(9);
        wal.append_intent(&checkpoint).unwrap();
        wal.sync_group().unwrap();
        let frames = SessionWalReader::open(dir.path(), sid)
            .unwrap()
            .read_committed_frames()
            .unwrap();
        assert_eq!(frames, vec![SessionWalFrame::Intent(checkpoint)]);
    }
}
