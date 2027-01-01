//! Durable commit log.
//!
//! Each successful commit appends `(session, first, last, delta)`. The delta
//! is the sessions whose ceiling moved since the previous commit, so the file
//! grows with the number of commits, not with commits times sessions. As-of
//! reads replay deltas up to that commit and recover the full vector.
//!
//! Embedded commits append without fsync; a checkpoint fsyncs the file, and
//! recovery rebuilds a lagging log from session WALs (D-050-23).
//!
//! v2 and v3 records are `len: u32`, body, `blake3[..8]`. The reader still
//! accepts v1 (`IDB_CMT2`) and v2 (`IDB_CMT3`) files, and open converts them
//! to v3 (`IDB_CMT4`).
//!
//! v3 adds folded sessions (D-050-45): a delta entry whose revision is
//! [`RevisionId::MAX`] removes that session, because it folded. A body may
//! end with `folded_below: u32` and `folded_ceiling` when those moved since
//! the previous record; a body without them leaves them unchanged. The new
//! magic keeps a build from before folding from misreading a removal as a
//! ceiling of `MAX`: it refuses the file instead.
//!
//! One worker owns the file. Writers send a record and do not take a lock
//! shared with writers of unrelated ids.

use crate::sealed::{self, DbRoot, FileCipher, FileKind, Nonces, Root};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex};

use crate::hlc::{HlcStamp, SessionId};
use crate::ids::RevisionId;
use crate::scope_commit::Span;
use crate::session::VersionVector;
use crate::task_pool::{Step, Task, TaskPool, Worker};

const MAGIC_V1: &[u8; 8] = b"IDB_CMT2";
const MAGIC_V2: &[u8; 8] = b"IDB_CMT3";
const MAGIC_V3: &[u8; 8] = b"IDB_CMT4";

/// `sync_all` calls on the commit log. Test-only.
#[doc(hidden)]
pub static TEST_COMMIT_LOG_FSYNC_COUNT: AtomicU64 = AtomicU64::new(0);

fn note_commit_fsync() {
    TEST_COMMIT_LOG_FSYNC_COUNT.fetch_add(1, Ordering::SeqCst);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitRecord {
    pub session: SessionId,
    pub first: RevisionId,
    pub last: RevisionId,
    pub vector: VersionVector,
}

#[derive(PartialEq, Eq)]
struct Stored {
    session: SessionId,
    first: RevisionId,
    last: RevisionId,
    delta: Vec<(SessionId, RevisionId)>,
    /// New `(folded_below, folded_ceiling)`, when they moved.
    folded: Option<(u32, RevisionId)>,
}

enum Cmd {
    Append(CommitRecord, bool, mpsc::Sender<io::Result<()>>),
    /// An unsynced append nobody waits for. A failure sets `async_failed`.
    AppendQueued(CommitRecord),
    Sync(mpsc::Sender<io::Result<()>>),
    Rewrite(Vec<CommitRecord>, mpsc::Sender<io::Result<()>>),
    Find(SessionId, RevisionId, mpsc::Sender<Option<CommitRecord>>),
    Records(mpsc::Sender<Vec<CommitRecord>>),
    /// The spans of the records from a position on.
    Spans(usize, mpsc::Sender<Vec<Span>>),
    VectorsAt(Vec<usize>, mpsc::Sender<Vec<VersionVector>>),
    Shutdown,
}

pub struct CommitLog {
    tx: SyncSender<Cmd>,
    task: Arc<Task>,
    /// Disconnects when the worker has stopped.
    stopped: Mutex<Receiver<()>>,
    /// Set when a queued append failed; cleared by `take_queued_failure`.
    async_failed: Arc<AtomicBool>,
}

impl CommitLog {
    /// Open the log with a thread of its own.
    pub fn open(root: &(impl Root + ?Sized)) -> io::Result<Self> {
        Self::open_in(root, &TaskPool::start("commit-log", 1)?)
    }

    /// Open the log on `pool`'s threads (D-050-70).
    pub(crate) fn open_in(root: &(impl Root + ?Sized), pool: &Arc<TaskPool>) -> io::Result<Self> {
        let dir = root.path().join("meta");
        crate::fsio::create_dir_all(&dir)?;
        discard_tmp(root);
        let path = dir.join("commits.bin");
        let records = if path.exists() {
            read_records(root, None)?
        } else {
            Vec::new()
        };
        let (tx, rx) = mpsc::sync_channel(64);
        let async_failed = Arc::new(AtomicBool::new(false));
        let (task, stopped) = Task::new(pool);
        task.install(LogWorker {
            current: replay(&records, records.len()),
            file: open_log(root).ok(),
            rx,
            root: DbRoot::of(root),
            records,
            failed: Arc::clone(&async_failed),
        });
        Ok(Self {
            tx,
            task,
            stopped: Mutex::new(stopped),
            async_failed,
        })
    }

    fn send(&self, cmd: Cmd) -> io::Result<()> {
        self.tx.send(cmd).map_err(|_| broken())?;
        self.task.notify();
        Ok(())
    }

    pub fn append(&self, record: CommitRecord) -> io::Result<()> {
        self.append_sync(record, true)
    }

    pub fn append_sync(&self, record: CommitRecord, sync: bool) -> io::Result<()> {
        self.start_append(record, sync)?.wait()
    }

    /// Queue an append and return without waiting for it, so a caller can
    /// fix the order under a lock and wait for the disk outside it.
    pub(crate) fn start_append(
        &self,
        record: CommitRecord,
        sync: bool,
    ) -> io::Result<PendingAppend> {
        let (done_tx, done_rx) = mpsc::channel();
        self.send(Cmd::Append(record, sync, done_tx))?;
        Ok(PendingAppend(done_rx))
    }

    /// Append without fsync and without waiting (D-050-49). Records stay in
    /// commit order, because the worker takes commands in the order sent,
    /// and a later `find`, `sync` or `records` sees this one. A failure
    /// shows up in [`Self::take_queued_failure`].
    pub fn append_queued(&self, record: CommitRecord) -> io::Result<()> {
        self.send(Cmd::AppendQueued(record))
    }

    /// Whether a queued append failed since the last call.
    pub fn take_queued_failure(&self) -> bool {
        self.async_failed.swap(false, Ordering::SeqCst)
    }

    pub fn sync(&self) -> io::Result<()> {
        let (done_tx, done_rx) = mpsc::channel();
        self.send(Cmd::Sync(done_tx))?;
        done_rx.recv().map_err(|_| broken())?
    }

    /// Replace the on-disk log and the worker's in-memory records.
    pub fn rewrite(&self, records: Vec<CommitRecord>) -> io::Result<()> {
        let (done_tx, done_rx) = mpsc::channel();
        self.send(Cmd::Rewrite(records, done_tx))?;
        done_rx.recv().map_err(|_| broken())?
    }

    pub fn records(&self) -> Vec<CommitRecord> {
        let (done_tx, done_rx) = mpsc::channel();
        if self.send(Cmd::Records(done_tx)).is_err() {
            return Vec::new();
        }
        done_rx.recv().unwrap_or_default()
    }

    /// The revisions each record covers, in commit order.
    pub(crate) fn spans(&self) -> io::Result<Vec<Span>> {
        self.spans_from(0)
    }

    /// [`Self::spans`] without the first `skip`.
    pub(crate) fn spans_from(&self, skip: usize) -> io::Result<Vec<Span>> {
        let (done_tx, done_rx) = mpsc::channel();
        self.send(Cmd::Spans(skip, done_tx))?;
        done_rx.recv().map_err(|_| broken())
    }

    /// The vectors of the records at `wanted`, which is ascending. One
    /// replay, and only those vectors are kept.
    pub(crate) fn vectors_at(&self, wanted: Vec<usize>) -> io::Result<Vec<VersionVector>> {
        let (done_tx, done_rx) = mpsc::channel();
        self.send(Cmd::VectorsAt(wanted, done_tx))?;
        done_rx.recv().map_err(|_| broken())
    }

    pub fn find(&self, session: SessionId, revision: RevisionId) -> Option<CommitRecord> {
        let (done_tx, done_rx) = mpsc::channel();
        self.send(Cmd::Find(session, revision, done_tx)).ok()?;
        done_rx.recv().ok().flatten()
    }
}

/// An append on its way to the log.
pub(crate) struct PendingAppend(mpsc::Receiver<io::Result<()>>);

impl PendingAppend {
    pub(crate) fn wait(self) -> io::Result<()> {
        self.0.recv().map_err(|_| broken())?
    }
}

impl Drop for CommitLog {
    fn drop(&mut self) {
        if self.send(Cmd::Shutdown).is_ok() {
            let stopped = self.stopped.get_mut().unwrap_or_else(|p| p.into_inner());
            let _ = stopped.recv();
        }
    }
}

struct LogWorker {
    rx: Receiver<Cmd>,
    root: DbRoot,
    records: Vec<Stored>,
    /// The vector after the last record.
    current: VersionVector,
    file: Option<LogFile>,
    failed: Arc<AtomicBool>,
}

impl Worker for LogWorker {
    fn step(&mut self) -> Step {
        let Self {
            rx,
            root,
            records,
            current,
            file,
            failed,
        } = self;
        let Ok(cmd) = rx.recv() else {
            return Step::Stop;
        };
        match cmd {
            Cmd::Shutdown => return Step::Stop,
            Cmd::AppendQueued(record) => {
                let stored = stored_after(current, &record);
                let result = match file.as_mut() {
                    Some(file) => append_record(file, &stored, false),
                    None => Err(broken()),
                };
                if result.is_ok() {
                    apply_stored(current, &stored);
                    records.push(stored);
                } else {
                    failed.store(true, Ordering::SeqCst);
                }
            }
            Cmd::Append(record, sync, done) => {
                let stored = stored_after(current, &record);
                let result = match file.as_mut() {
                    Some(file) => append_record(file, &stored, sync),
                    None => Err(broken()),
                };
                if result.is_ok() {
                    apply_stored(current, &stored);
                    records.push(stored);
                }
                let _ = done.send(result);
            }
            Cmd::Sync(done) => {
                let result = match file.as_mut() {
                    Some(file) => {
                        note_commit_fsync();
                        file.file.sync_all()
                    }
                    None => Err(broken()),
                };
                let _ = done.send(result);
            }
            Cmd::Rewrite(next, done) => {
                // Windows cannot rename over a file this process still holds.
                *file = None;
                let result = (|| {
                    rewrite(root, &next)?;
                    let stored = stored_from_records(&next);
                    *file = Some(open_log(root)?);
                    Ok(stored)
                })();
                match result {
                    Ok(stored) => {
                        *records = stored;
                        *current = replay(records, records.len());
                        let _ = done.send(Ok(()));
                    }
                    Err(err) => {
                        *file = open_log(root).ok();
                        let _ = done.send(Err(err));
                    }
                }
            }
            Cmd::Find(session, revision, done) => {
                let found = find_record(records, session, revision);
                let _ = done.send(found);
            }
            Cmd::Records(done) => {
                let out = records_to_public(records);
                let _ = done.send(out);
            }
            Cmd::Spans(skip, done) => {
                let out = records
                    .iter()
                    .skip(skip)
                    .map(|record| (record.session, record.first, record.last))
                    .collect();
                let _ = done.send(out);
            }
            Cmd::VectorsAt(wanted, done) => {
                let _ = done.send(vectors_at(records, &wanted));
            }
        }
        Step::Done
    }
}

/// The log, open for appending.
struct LogFile {
    file: File,
    cipher: Option<FileCipher>,
}

fn log_path(root: &(impl Root + ?Sized)) -> PathBuf {
    root.path().join("meta").join("commits.bin")
}

/// The bytes a new log starts with, and its cipher when it is sealed.
fn fresh(root: &(impl Root + ?Sized)) -> io::Result<(Vec<u8>, Option<FileCipher>)> {
    Ok(
        match sealed::start(root, &log_path(root), FileKind::CommitLog)? {
            Some((header, cipher)) => (header.to_vec(), Some(cipher)),
            None => (MAGIC_V3.to_vec(), None),
        },
    )
}

fn open_log(root: &(impl Root + ?Sized)) -> io::Result<LogFile> {
    let path = &log_path(root);
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(path)?;
    let cipher = if file.metadata()?.len() == 0 {
        let (start, cipher) = fresh(root)?;
        file.write_all(&start)?;
        file.sync_all()?;
        crate::fsio::sync_parent(path)?;
        cipher
    } else {
        let mut start = Vec::new();
        Read::by_ref(&mut file)
            .take(sealed::HEADER as u64)
            .read_to_end(&mut start)?;
        sealed::cipher(root, path, FileKind::CommitLog, &start)?
    };
    Ok(LogFile { file, cipher })
}

fn tmp_path(root: &(impl Root + ?Sized)) -> PathBuf {
    root.path().join("meta").join("commits.bin.tmp")
}

/// Drop an interrupted rewrite. The previous `commits.bin` is intact.
pub fn discard_tmp(root: &(impl Root + ?Sized)) {
    let tmp = tmp_path(root);
    if tmp.exists() {
        let _ = fs::remove_file(tmp);
    }
}

fn fsync_meta_dir(root: &(impl Root + ?Sized)) -> io::Result<()> {
    crate::fsio::sync_dir(&root.path().join("meta"))
}

/// Replace `meta/commits.bin` with `records`. Recovery uses this after
/// rebuilding a lagging log from session WALs. The rewrite is atomic:
/// tmp, fsync, rename. The `CommitLog` worker is not open yet.
pub fn rewrite(root: &(impl Root + ?Sized), records: &[CommitRecord]) -> io::Result<()> {
    let dir = root.path().join("meta");
    crate::fsio::create_dir_all(&dir)?;
    let tmp = tmp_path(root);
    let bytes = encode_log(root, records)?;
    {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, dir.join("commits.bin"))?;
    fsync_meta_dir(root)?;
    Ok(())
}

pub fn load(root: &(impl Root + ?Sized)) -> io::Result<Vec<CommitRecord>> {
    load_with_floor(root, None)
}

pub fn load_with_floor(
    root: &(impl Root + ?Sized),
    synced_len: Option<u64>,
) -> io::Result<Vec<CommitRecord>> {
    let path = root.path().join("meta").join("commits.bin");
    if !path.exists() {
        // A checkpoint that counted records says there was a file. Going on
        // without it would lose every commit's cut in silence (D-050-67).
        let start = match root.vault() {
            Some(_) => sealed::HEADER,
            None => MAGIC_V3.len(),
        };
        if synced_len.is_some_and(|len| len > start as u64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "commits.bin is missing; restore it, or accept the loss with \
                 Database::repair_commit_log",
            ));
        }
        return Ok(Vec::new());
    }
    let stored = read_records(root, synced_len)?;
    Ok(records_to_public(&stored))
}

/// Read the log of `root` through, up to byte `len`.
pub(crate) fn check(root: &(impl Root + ?Sized), len: u64) -> io::Result<()> {
    read_records(root, Some(len)).map(drop)
}

/// Write the records of `old` as the log of `new`. Returns whether they read
/// back the same.
pub(crate) fn copy(old: &impl Root, new: &impl Root) -> io::Result<bool> {
    let len = fs::metadata(log_path(old))?.len();
    let records = read_records(old, Some(len))?;
    let (mut bytes, cipher) = fresh(new)?;
    let mut nonces = Nonces::new(records.len());
    for record in &records {
        let at = bytes.len() as u64;
        put_record(&mut bytes, record, cipher.as_ref(), at, &mut nonces)?;
    }
    crate::fsio::write_atomic(&log_path(new), &bytes)?;
    Ok(read_records(new, Some(bytes.len() as u64))? == records)
}

/// Write back the records that still read and move the checkpoint's floor
/// to them. Returns how many there are.
pub(crate) fn repair(root: &(impl Root + ?Sized)) -> io::Result<usize> {
    let checkpoint = crate::checkpoint::load(root)?;
    let records = match load(root) {
        Err(err) if err.kind() == io::ErrorKind::InvalidData => Vec::new(),
        loaded => loaded?,
    };
    rewrite(root, &records)?;
    if let Some(mut checkpoint) = checkpoint {
        checkpoint.commits_len = crate::checkpoint::current_commits_len(root);
        crate::checkpoint::write(root, &checkpoint)?;
    }
    Ok(records.len())
}

/// If `commits.bin` is a v1 or v2 file, rewrite it as v3. Returns true when
/// a conversion ran, so the caller can ignore a stale checkpoint length.
pub fn convert_old_if_needed(root: &(impl Root + ?Sized)) -> io::Result<bool> {
    let path = root.path().join("meta").join("commits.bin");
    if !path.exists() {
        return Ok(false);
    }
    let bytes = fs::read(&path)?;
    let old = bytes.len() >= MAGIC_V1.len()
        && (&bytes[..MAGIC_V1.len()] == MAGIC_V1 || &bytes[..MAGIC_V2.len()] == MAGIC_V2);
    if old {
        let records = load(root)?;
        rewrite(root, &records)?;
        return Ok(true);
    }
    Ok(false)
}

/// Every record with its full vector, replaying the deltas once.
fn records_to_public(records: &[Stored]) -> Vec<CommitRecord> {
    let mut current = VersionVector::default();
    records
        .iter()
        .map(|record| {
            apply_stored(&mut current, record);
            CommitRecord {
                session: record.session,
                first: record.first,
                last: record.last,
                vector: current.clone(),
            }
        })
        .collect()
}

fn stored_from_records(records: &[CommitRecord]) -> Vec<Stored> {
    let mut current = VersionVector::default();
    let mut stored = Vec::with_capacity(records.len());
    for record in records {
        let next = stored_after(&current, record);
        apply_stored(&mut current, &next);
        stored.push(next);
    }
    stored
}

fn encode_log(root: &(impl Root + ?Sized), records: &[CommitRecord]) -> io::Result<Vec<u8>> {
    let (mut bytes, cipher) = fresh(root)?;
    let mut nonces = Nonces::new(records.len());
    for record in &stored_from_records(records) {
        let at = bytes.len() as u64;
        put_record(&mut bytes, record, cipher.as_ref(), at, &mut nonces)?;
    }
    Ok(bytes)
}

fn find_record(
    records: &[Stored],
    session: SessionId,
    revision: RevisionId,
) -> Option<CommitRecord> {
    let index = records.iter().position(|record| {
        record.session == session && record.first <= revision && revision <= record.last
    })?;
    let stored = &records[index];
    Some(CommitRecord {
        session: stored.session,
        first: stored.first,
        last: stored.last,
        vector: replay(records, index + 1),
    })
}

fn replay(records: &[Stored], through: usize) -> VersionVector {
    let mut current = VersionVector::default();
    for record in records.iter().take(through) {
        apply_stored(&mut current, record);
    }
    current
}

fn vectors_at(records: &[Stored], wanted: &[usize]) -> Vec<VersionVector> {
    let mut current = VersionVector::default();
    let mut out = Vec::with_capacity(wanted.len());
    for (at, record) in records.iter().enumerate() {
        if out.len() == wanted.len() {
            break;
        }
        apply_stored(&mut current, record);
        if wanted[out.len()] == at {
            out.push(current.clone());
        }
    }
    out
}

/// Apply one record's delta: set each named ceiling, drop each session
/// marked folded, and move the folded boundary when the record says so.
fn apply_stored(current: &mut VersionVector, record: &Stored) {
    let mut sessions = current.sessions().clone();
    for (session, revision) in &record.delta {
        if *revision == RevisionId::MAX {
            sessions.remove(session);
        } else {
            sessions.insert(*session, *revision);
        }
    }
    let (below, ceiling) = record
        .folded
        .unwrap_or((current.folded_below(), current.folded_ceiling()));
    *current = VersionVector::from_sessions(sessions).with_folded(below, ceiling);
}

/// The stored form of `record` after `previous`: the ceilings that moved,
/// the sessions that folded (as [`RevisionId::MAX`]), and the folded
/// boundary if it moved. Costs the open sessions of both vectors.
fn stored_after(previous: &VersionVector, record: &CommitRecord) -> Stored {
    let next = &record.vector;
    let mut delta: Vec<(SessionId, RevisionId)> = next
        .iter()
        .filter(|(session, revision)| previous.sessions().get(*session) != Some(*revision))
        .map(|(session, revision)| (*session, *revision))
        .collect();
    delta.extend(
        previous
            .iter()
            .filter(|(session, _)| !next.sessions().contains_key(*session))
            .map(|(session, _)| (*session, RevisionId::MAX)),
    );
    let folded = (next.folded_below() != previous.folded_below()
        || next.folded_ceiling() != previous.folded_ceiling())
    .then(|| (next.folded_below(), next.folded_ceiling()));
    Stored {
        session: record.session,
        first: record.first,
        last: record.last,
        delta,
        folded,
    }
}

fn append_record(log: &mut LogFile, record: &Stored, sync: bool) -> io::Result<()> {
    let file = &mut log.file;
    let mut bytes = Vec::new();
    let mut at = 0;
    if log.cipher.is_some() {
        // Appends land at the end of the file, wherever a failed one left it.
        at = file.metadata()?.len();
    } else if file.metadata()?.len() == 0 {
        bytes.extend_from_slice(MAGIC_V3);
    }
    put_record(
        &mut bytes,
        record,
        log.cipher.as_ref(),
        at,
        &mut Nonces::new(1),
    )?;
    file.write_all(&bytes)?;
    if sync {
        note_commit_fsync();
        file.sync_all()?;
    }
    Ok(())
}

fn broken() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "commit log thread stopped")
}

fn read_records(root: &(impl Root + ?Sized), synced_len: Option<u64>) -> io::Result<Vec<Stored>> {
    let path = log_path(root);
    let bytes = fs::read(&path)?;
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if let Some(cipher) = sealed::cipher(root, &path, FileKind::CommitLog, &bytes)? {
        return read_records_sealed(&bytes, synced_len, &cipher);
    }
    if bytes.len() >= MAGIC_V3.len() && &bytes[..MAGIC_V3.len()] == MAGIC_V3 {
        return read_records_framed(&bytes, synced_len, true);
    }
    if bytes.len() >= MAGIC_V2.len() && &bytes[..MAGIC_V2.len()] == MAGIC_V2 {
        return read_records_framed(&bytes, synced_len, false);
    }
    if bytes.len() >= MAGIC_V1.len() && &bytes[..MAGIC_V1.len()] == MAGIC_V1 {
        return read_records_v1(&bytes);
    }
    if bytes.len() < MAGIC_V1.len() {
        return finish_commit_load(synced_len, Vec::new(), 0);
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "commit log magic mismatch",
    ))
}

fn read_records_v1(bytes: &[u8]) -> io::Result<Vec<Stored>> {
    let mut pos = MAGIC_V1.len();
    let mut records = Vec::new();
    while pos < bytes.len() {
        match read_record_body(bytes, &mut pos, false) {
            Ok(Some(record)) => records.push(record),
            Ok(None) => break,
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(err) => return Err(err),
        }
    }
    Ok(records)
}

/// v2 and v3 records. Only v3 bodies may carry the folded trailer.
fn read_records_framed(
    bytes: &[u8],
    synced_len: Option<u64>,
    folded: bool,
) -> io::Result<Vec<Stored>> {
    let mut pos = MAGIC_V2.len();
    let mut records = Vec::new();
    while pos < bytes.len() {
        let record_start = pos;
        if bytes.len() - pos < 4 {
            return finish_commit_load(synced_len, records, record_start as u64);
        }
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if len == 0 {
            return finish_commit_load(synced_len, records, record_start as u64);
        }
        if bytes.len() - pos < len + 8 {
            return finish_commit_load(synced_len, records, record_start as u64);
        }
        let body = &bytes[pos..pos + len];
        let checksum = &bytes[pos + len..pos + len + 8];
        if &blake3::hash(body).as_bytes()[..8] != checksum {
            return finish_commit_load(synced_len, records, record_start as u64);
        }
        let mut body_pos = 0usize;
        match read_record_body(body, &mut body_pos, folded) {
            Ok(Some(record)) if body_pos == body.len() => {
                records.push(record);
                pos += len + 8;
            }
            _ => return finish_commit_load(synced_len, records, record_start as u64),
        }
    }
    finish_commit_load(synced_len, records, bytes.len() as u64)
}

fn read_records_sealed(
    bytes: &[u8],
    synced_len: Option<u64>,
    cipher: &FileCipher,
) -> io::Result<Vec<Stored>> {
    let mut at = sealed::HEADER;
    let mut records = Vec::new();
    while at < bytes.len() {
        let Ok((body, len)) = cipher.open_record(at as u64, &bytes[at..]) else {
            break;
        };
        let mut read = 0;
        match read_record_body(&body, &mut read, true) {
            Ok(Some(record)) if read == body.len() => records.push(record),
            _ => break,
        }
        at += len;
    }
    finish_commit_load(synced_len, records, at as u64)
}

fn finish_commit_load(
    synced_len: Option<u64>,
    records: Vec<Stored>,
    stop: u64,
) -> io::Result<Vec<Stored>> {
    if let Some(floor) = synced_len {
        if stop < floor {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "commits.bin corrupt below its checkpointed length",
            ));
        }
    }
    Ok(records)
}

/// Append `record` to `out`; a sealed one will stand at byte `at` of the log.
fn put_record(
    out: &mut Vec<u8>,
    record: &Stored,
    cipher: Option<&FileCipher>,
    at: u64,
    nonces: &mut Nonces,
) -> io::Result<()> {
    let mut body = Vec::new();
    write_record_body(&mut body, record);
    if let Some(cipher) = cipher {
        return cipher.seal_record(at, &body, out, nonces);
    }
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
    out.extend_from_slice(&blake3::hash(&body).as_bytes()[..8]);
    Ok(())
}

fn write_record_body(out: &mut Vec<u8>, record: &Stored) {
    out.extend_from_slice(&record.session.0.to_le_bytes());
    out.extend_from_slice(&record.first.stamp().pack().to_le_bytes());
    out.extend_from_slice(&record.last.stamp().pack().to_le_bytes());
    out.extend_from_slice(&(record.delta.len() as u32).to_le_bytes());
    for (session, revision) in &record.delta {
        out.extend_from_slice(&session.0.to_le_bytes());
        out.extend_from_slice(&revision.stamp().pack().to_le_bytes());
    }
    if let Some((below, ceiling)) = record.folded {
        out.extend_from_slice(&below.to_le_bytes());
        out.extend_from_slice(&ceiling.stamp().pack().to_le_bytes());
    }
}

/// Reads one record body. `framed` bodies (v2) are length-delimited, so
/// bytes left after the delta are the optional folded trailer
/// (`folded_below: u32`, `folded_ceiling: u128`). v1 bodies are
/// concatenated and never carry one.
fn read_record_body(bytes: &[u8], pos: &mut usize, framed: bool) -> io::Result<Option<Stored>> {
    if *pos == bytes.len() {
        return Ok(None);
    }
    let session = SessionId(read_u32(bytes, pos)?);
    let first = read_revision(bytes, pos)?;
    let last = read_revision(bytes, pos)?;
    let count = read_u32(bytes, pos)? as usize;
    let mut delta = Vec::with_capacity(count.min((bytes.len() - *pos) / 20));
    for _ in 0..count {
        let sid = SessionId(read_u32(bytes, pos)?);
        let revision = read_revision(bytes, pos)?;
        delta.push((sid, revision));
    }
    let folded = if framed && *pos < bytes.len() {
        let below = read_u32(bytes, pos)?;
        let ceiling = read_revision(bytes, pos)?;
        Some((below, ceiling))
    } else {
        None
    };
    Ok(Some(Stored {
        session,
        first,
        last,
        delta,
        folded,
    }))
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> io::Result<u32> {
    let slice = take(bytes, pos, 4)?;
    Ok(u32::from_le_bytes(slice.try_into().unwrap()))
}

fn read_revision(bytes: &[u8], pos: &mut usize) -> io::Result<RevisionId> {
    let slice = take(bytes, pos, 16)?;
    Ok(RevisionId::from_stamp(HlcStamp::unpack(
        u128::from_le_bytes(slice.try_into().unwrap()),
    )))
}

fn take<'a>(bytes: &'a [u8], pos: &mut usize, n: usize) -> io::Result<&'a [u8]> {
    let end = pos.checked_add(n).ok_or_else(|| {
        io::Error::new(io::ErrorKind::UnexpectedEof, "commit log record truncated")
    })?;
    if end > bytes.len() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "commit log record truncated",
        ));
    }
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn rev(n: u64) -> RevisionId {
        RevisionId::legacy(n)
    }

    fn record(session: u32, last: u64, vector: VersionVector) -> CommitRecord {
        CommitRecord {
            session: SessionId(session),
            first: rev(last),
            last: rev(last),
            vector,
        }
    }

    /// Sessions open, commit, finish and fold; the boundary moves.
    fn folding_history() -> Vec<CommitRecord> {
        let mut open = BTreeMap::new();
        open.insert(SessionId(0), rev(1));
        open.insert(SessionId(1), rev(2));
        open.insert(SessionId(2), rev(3));
        let a = VersionVector::from_sessions(open.clone()).with_folded(3, RevisionId::ZERO);
        open.remove(&SessionId(1));
        open.insert(SessionId(2), rev(4));
        let b = VersionVector::from_sessions(open.clone()).with_folded(3, rev(2));
        open.remove(&SessionId(2));
        open.insert(SessionId(5), rev(6));
        let c = VersionVector::from_sessions(open.clone()).with_folded(6, rev(4));
        vec![record(1, 2, a), record(2, 4, b), record(5, 6, c)]
    }

    #[test]
    fn folded_records_round_trip_through_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let records = folding_history();
        rewrite(dir.path(), &records).unwrap();
        assert_eq!(load(dir.path()).unwrap(), records);
        let log = CommitLog::open(dir.path()).unwrap();
        assert_eq!(log.records(), records);
        assert_eq!(log.find(SessionId(2), rev(4)).unwrap(), records[1]);
        let mut more = records[2].vector.clone();
        more.remove(SessionId(5));
        let more = more.with_folded(7, rev(6));
        let next = record(0, 7, more);
        log.append(next.clone()).unwrap();
        drop(log);
        let mut expected = records;
        expected.push(next);
        assert_eq!(load(dir.path()).unwrap(), expected);
    }

    #[test]
    fn a_v2_log_converts_to_v3_and_reads_the_same() {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("meta");
        fs::create_dir_all(&meta).unwrap();
        let mut full = BTreeMap::new();
        let mut records = Vec::new();
        let mut bytes = Vec::from(MAGIC_V2.as_slice());
        let mut previous: BTreeMap<SessionId, RevisionId> = BTreeMap::new();
        for session in 1..=4u32 {
            full.insert(SessionId(session), rev(u64::from(session)));
            let vector = VersionVector::from_sessions(full.clone());
            let delta: Vec<(SessionId, RevisionId)> = full
                .iter()
                .filter(|(s, r)| previous.get(*s) != Some(*r))
                .map(|(s, r)| (*s, *r))
                .collect();
            previous = full.clone();
            let stored = Stored {
                session: SessionId(session),
                first: rev(u64::from(session)),
                last: rev(u64::from(session)),
                delta,
                folded: None,
            };
            put_record(&mut bytes, &stored, None, 0, &mut Nonces::new(1)).unwrap();
            records.push(record(session, u64::from(session), vector));
        }
        fs::write(meta.join("commits.bin"), &bytes).unwrap();
        assert_eq!(load(dir.path()).unwrap(), records, "v2 reads as before");
        assert!(convert_old_if_needed(dir.path()).unwrap());
        let converted = fs::read(meta.join("commits.bin")).unwrap();
        assert_eq!(&converted[..8], MAGIC_V3);
        assert_eq!(load(dir.path()).unwrap(), records);
        assert!(!convert_old_if_needed(dir.path()).unwrap());
    }

    #[test]
    fn a_v2_body_with_trailing_bytes_is_torn() {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("meta");
        fs::create_dir_all(&meta).unwrap();
        let stored = Stored {
            session: SessionId(1),
            first: rev(1),
            last: rev(1),
            delta: vec![(SessionId(1), rev(1))],
            folded: Some((2, rev(1))),
        };
        let mut bytes = Vec::from(MAGIC_V2.as_slice());
        put_record(&mut bytes, &stored, None, 0, &mut Nonces::new(1)).unwrap();
        fs::write(meta.join("commits.bin"), &bytes).unwrap();
        assert!(
            load(dir.path()).unwrap().is_empty(),
            "v2 never has a trailer"
        );
    }
}
