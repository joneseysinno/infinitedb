//! The saves of a database, numbered in the order it got them.
//!
//! Both sides of a sync have to say "everything up to here". The engine's own
//! cursors cannot say it to another computer for long: after a crash, commits
//! that overlapped may come in another order, and a cursor in between would
//! then skip one. So each database that syncs has a journal beside it, a
//! small file that only grows, and a place in it is one number.
//!
//! The journal can be made again from the database, but not with the same
//! numbers. So nobody is told a number before it is on the disk.

use std::collections::{BTreeMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use infinite_db::replica::ReplicaId;
use infinite_db::{CommitSpan, Database, HlcStamp, RevisionId, SessionId};

use crate::error::SyncError;
use crate::files::{folder_of, read_if_there, sync_dir};

const MAGIC: &[u8; 8] = b"IDBSYNJ1";
const SPAN_BYTES: usize = 36;

/// One save: who wrote it, and the commits that hold it here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub origin: ReplicaId,
    first: CommitSpan,
    /// Only when a crash cut the import in two.
    more: Vec<CommitSpan>,
}

impl Entry {
    pub fn spans(&self) -> Vec<CommitSpan> {
        [&[self.first], self.more.as_slice()].concat()
    }

    fn encode(&self, out: &mut Vec<u8>) {
        let spans = self.spans();
        let mut body = Vec::with_capacity(16 + spans.len() * SPAN_BYTES);
        body.extend_from_slice(&self.origin.0.to_le_bytes());
        for span in spans {
            body.extend_from_slice(&span.session.0.to_le_bytes());
            body.extend_from_slice(&span.first.stamp().pack().to_le_bytes());
            body.extend_from_slice(&span.last.stamp().pack().to_le_bytes());
        }
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(&body);
        out.extend_from_slice(&blake3::hash(&body).as_bytes()[..8]);
    }

    fn decode(body: &[u8]) -> Option<Self> {
        let (origin, rows) = body.split_at_checked(16)?;
        if rows.is_empty() || rows.len() % SPAN_BYTES != 0 {
            return None;
        }
        let revision = |bytes: &[u8]| {
            let packed = u128::from_le_bytes(bytes.try_into().expect("16 bytes"));
            RevisionId::from_stamp(HlcStamp::unpack(packed))
        };
        let mut spans = rows.chunks_exact(SPAN_BYTES).map(|row| CommitSpan {
            session: SessionId(u32::from_le_bytes(row[..4].try_into().expect("4 bytes"))),
            first: revision(&row[4..20]),
            last: revision(&row[20..]),
        });
        Some(Self {
            origin: ReplicaId(u128::from_le_bytes(origin.try_into().expect("16 bytes"))),
            first: spans.next()?,
            more: spans.collect(),
        })
    }
}

/// The entries at the start of `bytes`, and how many bytes they take. What
/// follows was being written when the power went.
fn read_entries(bytes: &[u8]) -> (Vec<Entry>, usize) {
    let mut entries = Vec::new();
    let mut at = MAGIC.len();
    loop {
        let rest = &bytes[at..];
        let entry = rest.split_at_checked(4).and_then(|(length, rest)| {
            let length = u32::from_le_bytes(length.try_into().expect("4 bytes")) as usize;
            let (body, rest) = rest.split_at_checked(length)?;
            let whole = rest.get(..8)? == &blake3::hash(body).as_bytes()[..8];
            whole.then(|| Some((Entry::decode(body)?, 4 + length + 8)))?
        });
        let Some((entry, length)) = entry else {
            return (entries, at);
        };
        entries.push(entry);
        at += length;
    }
}

pub struct Journal {
    path: PathBuf,
    file: File,
    entries: Vec<Entry>,
    /// How many of the database's commits are in `entries`, and the last one.
    position: usize,
    last: Option<CommitSpan>,
    /// Entries the database no longer has.
    lost: usize,
}

impl Journal {
    /// Open the journal at `path`, or start one. It holds what it held
    /// before; [`Self::refresh`] adds what the database has beside that.
    pub fn open(path: &Path, db: &Database) -> Result<Self, SyncError> {
        let bytes = read_if_there(path)?.unwrap_or_default();
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        let (entries, end) = if bytes.len() < MAGIC.len() {
            file.set_len(0)?;
            file.write_all(MAGIC)?;
            (Vec::new(), MAGIC.len())
        } else if bytes.starts_with(MAGIC) {
            read_entries(&bytes)
        } else {
            return Err(SyncError::Local(format!(
                "{} is not a sync journal, or one of a newer version",
                path.display()
            )));
        };
        file.set_len(end as u64)?;
        file.seek(SeekFrom::End(0))?;
        file.sync_all()?;
        sync_dir(folder_of(path))?;
        let recorded: HashSet<CommitSpan> = db.commits_from(0)?.into_iter().collect();
        let gone = |span: &CommitSpan| {
            // A commit without a record is one that a crash cut in two.
            !recorded.contains(span) && db.commit_claims(span).is_ok_and(|found| found.is_empty())
        };
        let lost = entries
            .iter()
            .filter(|entry| gone(&entry.first) || entry.more.iter().any(gone))
            .count();
        Ok(Self {
            path: path.to_path_buf(),
            file,
            entries,
            position: 0,
            last: None,
            lost,
        })
    }

    /// Forget every entry and start again from the database. Every number
    /// given out before is void.
    pub fn restart(&mut self, db: &Database) -> Result<(), SyncError> {
        self.file.set_len(MAGIC.len() as u64)?;
        self.file.seek(SeekFrom::End(0))?;
        self.file.sync_all()?;
        self.entries.clear();
        self.position = 0;
        self.last = None;
        self.lost = 0;
        self.refresh(db)
    }

    /// Entries whose claims the database does not have. Not zero means it was
    /// put back from a backup, or lost its last commits in a power cut.
    pub fn lost(&self) -> usize {
        self.lost
    }

    pub fn len(&self) -> u64 {
        self.entries.len() as u64
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The entries after the first `after`.
    pub fn after(&self, after: u64) -> &[Entry] {
        let after = usize::try_from(after).unwrap_or(usize::MAX);
        self.entries.get(after..).unwrap_or_default()
    }

    /// The local sessions the entries name.
    pub fn sessions(&self) -> HashSet<SessionId> {
        let all = self.entries.iter().flat_map(Entry::spans);
        all.map(|span| span.session).collect()
    }

    /// Add the commits made since the last call.
    pub fn refresh(&mut self, db: &Database) -> Result<(), SyncError> {
        if let (Some(last), Some(before)) = (self.last, self.position.checked_sub(1)) {
            let mut commits = db.commits_from(before)?;
            // Unless commits were put between older ones.
            if commits.first() == Some(&last) {
                let fresh = commits.split_off(1);
                return self.follow(db, self.position + fresh.len(), fresh);
            }
        }
        self.record_torn(db)?;
        let known: HashSet<CommitSpan> = self.entries.iter().flat_map(Entry::spans).collect();
        let mut commits = db.commits_from(0)?;
        let (position, last) = (commits.len(), commits.last().copied());
        commits.retain(|span| !known.contains(span));
        self.follow(db, position, commits)?;
        self.last = last;
        Ok(())
    }

    fn follow(
        &mut self,
        db: &Database,
        position: usize,
        fresh: Vec<CommitSpan>,
    ) -> Result<(), SyncError> {
        let last = fresh.last().copied().or(self.last);
        self.record(db, fresh.into_iter().map(|span| vec![span]).collect())?;
        self.position = position;
        self.last = last;
        Ok(())
    }

    /// Add imports that ended in a crash after their claims were written and
    /// before their commit was.
    fn record_torn(&mut self, db: &Database) -> Result<(), SyncError> {
        let here = db.replica_id()?;
        let sessions = self.sessions();
        let mut torn: BTreeMap<SessionId, CommitSpan> = BTreeMap::new();
        let mut own = 0;
        for claim in db.unrecorded_claims()? {
            if db.writer_of(claim.session)?.replica == here {
                own += 1;
            } else if !sessions.contains(&claim.session) {
                // A session of an import holds one save.
                let span = torn.entry(claim.session).or_insert(CommitSpan {
                    session: claim.session,
                    first: claim.revision,
                    last: claim.revision,
                });
                span.last = claim.revision;
            }
        }
        if own > 0 {
            return Err(SyncError::Unrecorded { claims: own });
        }
        self.record(db, torn.into_values().map(|span| vec![span]).collect())
    }

    /// Add saves, each the commits that hold it.
    pub fn record(&mut self, db: &Database, saves: Vec<Vec<CommitSpan>>) -> Result<(), SyncError> {
        let mut fresh = Vec::with_capacity(saves.len());
        for spans in saves {
            let mut spans = spans.into_iter();
            let Some(first) = spans.next() else {
                continue;
            };
            fresh.push(Entry {
                origin: db.writer_of(first.session)?.replica,
                first,
                more: spans.collect(),
            });
        }
        if fresh.is_empty() {
            return Ok(());
        }
        let mut bytes = Vec::new();
        fresh.iter().for_each(|entry| entry.encode(&mut bytes));
        let end = self.file.stream_position()?;
        let written = self
            .file
            .write_all(&bytes)
            .and_then(|()| self.file.sync_all());
        if let Err(err) = written {
            // What is half there must not stand before the next entry.
            let _ = self.file.set_len(end);
            let _ = self.file.seek(SeekFrom::Start(end));
            return Err(
                io::Error::new(err.kind(), format!("{}: {err}", self.path.display())).into(),
            );
        }
        self.entries.extend(fresh);
        Ok(())
    }
}
