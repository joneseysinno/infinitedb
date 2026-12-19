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
//! v2 records are `len: u32`, body, `blake3[..8]`. The reader still accepts
//! v1 (`IDB_CMT2`) files and open converts them to v2.
//!
//! One I/O thread owns the file. Writers send a record and do not take a lock
//! shared with writers of unrelated ids.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread::JoinHandle;

use crate::hlc::{HlcStamp, SessionId};
use crate::ids::RevisionId;
use crate::session::VersionVector;

const MAGIC_V1: &[u8; 8] = b"IDB_CMT2";
const MAGIC_V2: &[u8; 8] = b"IDB_CMT3";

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

struct Stored {
    session: SessionId,
    first: RevisionId,
    last: RevisionId,
    delta: Vec<(SessionId, RevisionId)>,
}

enum Cmd {
    Append(CommitRecord, bool, mpsc::Sender<io::Result<()>>),
    Sync(mpsc::Sender<io::Result<()>>),
    Rewrite(Vec<CommitRecord>, mpsc::Sender<io::Result<()>>),
    Find(SessionId, RevisionId, mpsc::Sender<Option<CommitRecord>>),
    Records(mpsc::Sender<Vec<CommitRecord>>),
    Shutdown,
}

pub struct CommitLog {
    tx: SyncSender<Cmd>,
    join: Option<JoinHandle<()>>,
}

impl CommitLog {
    pub fn open(root: &Path) -> io::Result<Self> {
        let dir = root.join("meta");
        fs::create_dir_all(&dir)?;
        discard_tmp(root);
        let path = dir.join("commits.bin");
        let records = if path.exists() {
            read_records(&path, None)?
        } else {
            Vec::new()
        };
        let (tx, rx) = mpsc::sync_channel(64);
        let join = std::thread::Builder::new()
            .name("commit-log".into())
            .spawn(move || worker(rx, path, records))?;
        Ok(Self {
            tx,
            join: Some(join),
        })
    }

    pub fn append(&self, record: CommitRecord) -> io::Result<()> {
        self.append_sync(record, true)
    }

    pub fn append_sync(&self, record: CommitRecord, sync: bool) -> io::Result<()> {
        let (done_tx, done_rx) = mpsc::channel();
        self.tx
            .send(Cmd::Append(record, sync, done_tx))
            .map_err(|_| broken())?;
        done_rx.recv().map_err(|_| broken())?
    }

    pub fn sync(&self) -> io::Result<()> {
        let (done_tx, done_rx) = mpsc::channel();
        self.tx.send(Cmd::Sync(done_tx)).map_err(|_| broken())?;
        done_rx.recv().map_err(|_| broken())?
    }

    /// Replace the on-disk log and the worker's in-memory records.
    pub fn rewrite(&self, records: Vec<CommitRecord>) -> io::Result<()> {
        let (done_tx, done_rx) = mpsc::channel();
        self.tx
            .send(Cmd::Rewrite(records, done_tx))
            .map_err(|_| broken())?;
        done_rx.recv().map_err(|_| broken())?
    }

    pub fn records(&self) -> Vec<CommitRecord> {
        let (done_tx, done_rx) = mpsc::channel();
        if self.tx.send(Cmd::Records(done_tx)).is_err() {
            return Vec::new();
        }
        done_rx.recv().unwrap_or_default()
    }

    pub fn find(&self, session: SessionId, revision: RevisionId) -> Option<CommitRecord> {
        let (done_tx, done_rx) = mpsc::channel();
        self.tx.send(Cmd::Find(session, revision, done_tx)).ok()?;
        done_rx.recv().ok().flatten()
    }
}

impl Drop for CommitLog {
    fn drop(&mut self) {
        let _ = self.tx.send(Cmd::Shutdown);
        if let Some(handle) = self.join.take() {
            let _ = handle.join();
        }
    }
}

fn worker(rx: Receiver<Cmd>, path: PathBuf, mut records: Vec<Stored>) {
    let mut current = replay(&records, records.len());
    let mut file = open_log(&path).ok();
    while let Ok(cmd) = rx.recv() {
        match cmd {
            Cmd::Shutdown => break,
            Cmd::Append(record, sync, done) => {
                let delta = delta_from(&current, &record.vector);
                let result = match file.as_mut() {
                    Some(file) => append_record(file, &record, &delta, sync),
                    None => Err(broken()),
                };
                if result.is_ok() {
                    apply_delta(&mut current, &delta);
                    records.push(Stored {
                        session: record.session,
                        first: record.first,
                        last: record.last,
                        delta,
                    });
                }
                let _ = done.send(result);
            }
            Cmd::Sync(done) => {
                let result = match file.as_mut() {
                    Some(file) => {
                        note_commit_fsync();
                        file.sync_all()
                    }
                    None => Err(broken()),
                };
                let _ = done.send(result);
            }
            Cmd::Rewrite(next, done) => {
                // Windows cannot rename over a file this process still holds.
                file = None;
                let result = (|| {
                    let root = path
                        .parent()
                        .and_then(|meta| meta.parent())
                        .unwrap_or_else(|| Path::new("."));
                    rewrite(root, &next)?;
                    let stored = stored_from_records(&next);
                    file = Some(open_log(&path)?);
                    Ok(stored)
                })();
                match result {
                    Ok(stored) => {
                        records = stored;
                        current = replay(&records, records.len());
                        let _ = done.send(Ok(()));
                    }
                    Err(err) => {
                        file = open_log(&path).ok();
                        let _ = done.send(Err(err));
                    }
                }
            }
            Cmd::Find(session, revision, done) => {
                let found = find_record(&records, session, revision);
                let _ = done.send(found);
            }
            Cmd::Records(done) => {
                let out = records_to_public(&records);
                let _ = done.send(out);
            }
        }
    }
}

fn open_log(path: &Path) -> io::Result<File> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(path)?;
    if file.metadata()?.len() == 0 {
        file.write_all(MAGIC_V2)?;
        file.sync_all()?;
    }
    Ok(file)
}

fn tmp_path(root: &Path) -> PathBuf {
    root.join("meta").join("commits.bin.tmp")
}

/// Drop an interrupted rewrite. The previous `commits.bin` is intact.
pub fn discard_tmp(root: &Path) {
    let tmp = tmp_path(root);
    if tmp.exists() {
        let _ = fs::remove_file(tmp);
    }
}

fn fsync_meta_dir(root: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(root.join("meta"))?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = root;
    }
    Ok(())
}

/// Replace `meta/commits.bin` with `records`. Recovery uses this after
/// rebuilding a lagging log from session WALs. The rewrite is atomic:
/// tmp, fsync, rename. The `CommitLog` worker is not open yet.
pub fn rewrite(root: &Path, records: &[CommitRecord]) -> io::Result<()> {
    let dir = root.join("meta");
    fs::create_dir_all(&dir)?;
    let tmp = tmp_path(root);
    let bytes = encode_v2(records);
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

pub fn load(root: &Path) -> io::Result<Vec<CommitRecord>> {
    load_with_floor(root, None)
}

pub fn load_with_floor(root: &Path, synced_len: Option<u64>) -> io::Result<Vec<CommitRecord>> {
    let path = root.join("meta").join("commits.bin");
    if !path.exists() {
        return Ok(Vec::new());
    }
    let stored = read_records(&path, synced_len)?;
    Ok(records_to_public(&stored))
}

/// If `commits.bin` is a v1 file, rewrite it as v2. Returns true when a
/// conversion ran, so the caller can ignore a stale checkpoint length.
pub fn convert_v1_if_needed(root: &Path) -> io::Result<bool> {
    let path = root.join("meta").join("commits.bin");
    if !path.exists() {
        return Ok(false);
    }
    let bytes = fs::read(&path)?;
    if bytes.len() >= MAGIC_V1.len() && &bytes[..MAGIC_V1.len()] == MAGIC_V1 {
        let records = load(root)?;
        rewrite(root, &records)?;
        return Ok(true);
    }
    Ok(false)
}

fn records_to_public(records: &[Stored]) -> Vec<CommitRecord> {
    (0..records.len())
        .map(|index| {
            let record = &records[index];
            CommitRecord {
                session: record.session,
                first: record.first,
                last: record.last,
                vector: VersionVector(replay(records, index + 1)),
            }
        })
        .collect()
}

fn stored_from_records(records: &[CommitRecord]) -> Vec<Stored> {
    let mut current = BTreeMap::new();
    let mut stored = Vec::with_capacity(records.len());
    for record in records {
        let delta = delta_from(&current, &record.vector);
        apply_delta(&mut current, &delta);
        stored.push(Stored {
            session: record.session,
            first: record.first,
            last: record.last,
            delta,
        });
    }
    stored
}

fn encode_v2(records: &[CommitRecord]) -> Vec<u8> {
    let mut bytes = Vec::from(MAGIC_V2.as_slice());
    let stored = stored_from_records(records);
    for record in &stored {
        write_record_v2(&mut bytes, record);
    }
    bytes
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
        vector: VersionVector(replay(records, index + 1)),
    })
}

fn replay(records: &[Stored], through: usize) -> BTreeMap<SessionId, RevisionId> {
    let mut current = BTreeMap::new();
    for record in records.iter().take(through) {
        apply_delta(&mut current, &record.delta);
    }
    current
}

fn apply_delta(current: &mut BTreeMap<SessionId, RevisionId>, delta: &[(SessionId, RevisionId)]) {
    for (session, revision) in delta {
        current.insert(*session, *revision);
    }
}

fn delta_from(
    previous: &BTreeMap<SessionId, RevisionId>,
    next: &VersionVector,
) -> Vec<(SessionId, RevisionId)> {
    next.iter()
        .filter(|(session, revision)| previous.get(*session) != Some(*revision))
        .map(|(session, revision)| (*session, *revision))
        .collect()
}

fn append_record(
    file: &mut File,
    record: &CommitRecord,
    delta: &[(SessionId, RevisionId)],
    sync: bool,
) -> io::Result<()> {
    let mut bytes = Vec::new();
    if file.metadata()?.len() == 0 {
        bytes.extend_from_slice(MAGIC_V2);
    }
    write_record_v2(
        &mut bytes,
        &Stored {
            session: record.session,
            first: record.first,
            last: record.last,
            delta: delta.to_vec(),
        },
    );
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

fn read_records(path: &Path, synced_len: Option<u64>) -> io::Result<Vec<Stored>> {
    let bytes = fs::read(path)?;
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if bytes.len() >= MAGIC_V2.len() && &bytes[..MAGIC_V2.len()] == MAGIC_V2 {
        return read_records_v2(&bytes, synced_len);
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
        match read_record_body(bytes, &mut pos) {
            Ok(Some(record)) => records.push(record),
            Ok(None) => break,
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(err) => return Err(err),
        }
    }
    Ok(records)
}

fn read_records_v2(bytes: &[u8], synced_len: Option<u64>) -> io::Result<Vec<Stored>> {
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
        match read_record_body(body, &mut body_pos) {
            Ok(Some(record)) if body_pos == body.len() => {
                records.push(record);
                pos += len + 8;
            }
            _ => return finish_commit_load(synced_len, records, record_start as u64),
        }
    }
    finish_commit_load(synced_len, records, bytes.len() as u64)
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

fn write_record_v2(out: &mut Vec<u8>, record: &Stored) {
    let mut body = Vec::new();
    write_record_body(&mut body, record);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
    out.extend_from_slice(&blake3::hash(&body).as_bytes()[..8]);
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
}

fn read_record_body(bytes: &[u8], pos: &mut usize) -> io::Result<Option<Stored>> {
    if *pos == bytes.len() {
        return Ok(None);
    }
    let session = SessionId(read_u32(bytes, pos)?);
    let first = read_revision(bytes, pos)?;
    let last = read_revision(bytes, pos)?;
    let count = read_u32(bytes, pos)? as usize;
    let mut delta = Vec::with_capacity(count);
    for _ in 0..count {
        let sid = SessionId(read_u32(bytes, pos)?);
        let revision = read_revision(bytes, pos)?;
        delta.push((sid, revision));
    }
    Ok(Some(Stored {
        session,
        first,
        last,
        delta,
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
