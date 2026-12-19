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
//! One I/O thread owns the file. Writers send a record and do not take a lock
//! shared with writers of unrelated ids.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread::JoinHandle;

use crate::hlc::{HlcStamp, SessionId};
use crate::ids::RevisionId;
use crate::session::VersionVector;

const MAGIC: &[u8; 8] = b"IDB_CMT2";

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
        let path = dir.join("commits.bin");
        let records = if path.exists() {
            read_records(&path)?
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
                    Some(file) => append_record(file, &path, &record, &delta, sync),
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
                    Some(file) => file.sync_all(),
                    None => Err(broken()),
                };
                let _ = done.send(result);
            }
            Cmd::Find(session, revision, done) => {
                let found = find_record(&records, session, revision);
                let _ = done.send(found);
            }
            Cmd::Records(done) => {
                let out = (0..records.len())
                    .map(|index| {
                        let stored = &records[index];
                        CommitRecord {
                            session: stored.session,
                            first: stored.first,
                            last: stored.last,
                            vector: VersionVector(replay(&records, index + 1)),
                        }
                    })
                    .collect();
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
        file.write_all(MAGIC)?;
        file.sync_all()?;
    }
    Ok(file)
}

/// Replace `meta/commits.bin` with `records`. Recovery uses this after
/// rebuilding a lagging log from session WALs.
pub fn rewrite(root: &Path, records: &[CommitRecord]) -> io::Result<()> {
    let dir = root.join("meta");
    fs::create_dir_all(&dir)?;
    let path = dir.join("commits.bin");
    let mut bytes = Vec::from(MAGIC.as_slice());
    let mut current = BTreeMap::new();
    for record in records {
        let delta = delta_from(&current, &record.vector);
        write_record(&mut bytes, record, &delta);
        apply_delta(&mut current, &delta);
    }
    fs::write(&path, bytes)?;
    let file = OpenOptions::new().write(true).open(&path)?;
    file.sync_all()
}

pub fn load(root: &Path) -> io::Result<Vec<CommitRecord>> {
    let path = root.join("meta").join("commits.bin");
    if !path.exists() {
        return Ok(Vec::new());
    }
    let stored = read_records(&path)?;
    Ok((0..stored.len())
        .map(|index| {
            let record = &stored[index];
            CommitRecord {
                session: record.session,
                first: record.first,
                last: record.last,
                vector: VersionVector(replay(&stored, index + 1)),
            }
        })
        .collect())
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
    path: &Path,
    record: &CommitRecord,
    delta: &[(SessionId, RevisionId)],
    sync: bool,
) -> io::Result<()> {
    let mut bytes = Vec::new();
    if file.metadata()?.len() == 0 {
        bytes.extend_from_slice(MAGIC);
    }
    write_record(&mut bytes, record, delta);
    file.write_all(&bytes)?;
    if sync {
        file.sync_all()?;
    }
    let _ = path;
    Ok(())
}

fn broken() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "commit log thread stopped")
}

fn read_records(path: &Path) -> io::Result<Vec<Stored>> {
    let bytes = fs::read(path)?;
    if bytes.len() < MAGIC.len() {
        return Ok(Vec::new());
    }
    if &bytes[..MAGIC.len()] != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "commit log magic mismatch",
        ));
    }
    let mut pos = MAGIC.len();
    let mut records = Vec::new();
    while pos < bytes.len() {
        match read_record(&bytes, &mut pos) {
            Ok(Some(record)) => records.push(record),
            Ok(None) => break,
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(err) => return Err(err),
        }
    }
    Ok(records)
}

fn write_record(out: &mut Vec<u8>, record: &CommitRecord, delta: &[(SessionId, RevisionId)]) {
    out.extend_from_slice(&record.session.0.to_le_bytes());
    out.extend_from_slice(&record.first.stamp().pack().to_le_bytes());
    out.extend_from_slice(&record.last.stamp().pack().to_le_bytes());
    out.extend_from_slice(&(delta.len() as u32).to_le_bytes());
    for (session, revision) in delta {
        out.extend_from_slice(&session.0.to_le_bytes());
        out.extend_from_slice(&revision.stamp().pack().to_le_bytes());
    }
}

fn read_record(bytes: &[u8], pos: &mut usize) -> io::Result<Option<Stored>> {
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
