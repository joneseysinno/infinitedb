//! Per-session WAL retirement.
//!
//! Three gates, unchanged from 0.4.1: sealed through the highest revision,
//! replication confirmed through it, and collision evaluation through it.
//! [`ReplicationGatePolicy::NotApplicable`] certifies replication on its own.
//! Each session's record sits behind that session's mutex. The map lock is
//! taken to find the record, not to append a claim.

use crate::sealed::{self, DbRoot, Root};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};

use crate::hlc::{HlcStamp, SessionId};
use crate::ids::RevisionId;
use crate::lock_audit::{unwrap_lock, unwrap_read, unwrap_write};
use crate::replication_gate::ReplicationGatePolicy;
use crate::session_wal::{LogCheck, SessionWalWriter, wal_path};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionWalRetirement {
    pub highest: RevisionId,
    pub sealed: Option<RevisionId>,
    pub replication: Option<RevisionId>,
    pub collision: Option<RevisionId>,
}

impl Default for SessionWalRetirement {
    fn default() -> Self {
        Self {
            highest: RevisionId::ZERO,
            sealed: None,
            replication: None,
            collision: None,
        }
    }
}

impl SessionWalRetirement {
    pub fn eligible(&self, policy: ReplicationGatePolicy) -> bool {
        if self.highest == RevisionId::ZERO {
            return false;
        }
        let replication = match policy {
            ReplicationGatePolicy::NotApplicable => Some(self.highest),
            ReplicationGatePolicy::Required => self.replication,
        };
        match (self.sealed, replication, self.collision) {
            (Some(sealed), Some(replication), Some(collision)) => {
                let certified = sealed.min(replication).min(collision);
                self.highest <= certified
            }
            _ => false,
        }
    }

    fn encode(&self) -> [u8; 67] {
        let mut out = [0u8; 67];
        out[..16].copy_from_slice(&self.highest.stamp().pack().to_le_bytes());
        write_opt(&mut out[16..33], self.sealed);
        write_opt(&mut out[33..50], self.replication);
        write_opt(&mut out[50..67], self.collision);
        out
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != 67 {
            return None;
        }
        Some(Self {
            highest: unpack(&bytes[..16]),
            sealed: read_opt(&bytes[16..33]),
            replication: read_opt(&bytes[33..50]),
            collision: read_opt(&bytes[50..67]),
        })
    }
}

fn write_opt(dest: &mut [u8], rev: Option<RevisionId>) {
    if let Some(rev) = rev {
        dest[0] = 1;
        dest[1..17].copy_from_slice(&rev.stamp().pack().to_le_bytes());
    }
}

fn read_opt(bytes: &[u8]) -> Option<RevisionId> {
    if bytes.first().copied() == Some(1) {
        Some(unpack(&bytes[1..17]))
    } else {
        None
    }
}

fn unpack(bytes: &[u8]) -> RevisionId {
    let mut raw = [0u8; 16];
    raw.copy_from_slice(bytes);
    RevisionId::from_stamp(HlcStamp::unpack(u128::from_le_bytes(raw)))
}

fn retirement_path(root: &(impl Root + ?Sized), session: SessionId) -> PathBuf {
    root.path()
        .join("sessions")
        .join(format!("{}.retire", session.0))
}

/// The log of a closed session that a checkpoint covers.
struct CoveredLog {
    session: SessionId,
    /// How far it was read, once that has begun.
    check: Option<LogCheck>,
}

pub struct SessionWalStore {
    root: DbRoot,
    retirements: RwLock<BTreeMap<u32, Arc<Mutex<SessionWalRetirement>>>>,
    quarantined: Mutex<BTreeMap<u32, String>>,
    torn: Mutex<BTreeMap<u32, String>>,
    live: Mutex<BTreeSet<u32>>,
    writers: Mutex<BTreeMap<u32, std::sync::Weak<Mutex<Option<SessionWalWriter>>>>>,
    held: Mutex<BTreeSet<u32>>,
    /// Sessions whose WAL holds a durable intent that is not yet on the shards.
    /// Checkpoint must not truncate or gc these logs.
    retain_wal: Mutex<BTreeSet<u32>>,
    /// Closed sessions whose log a checkpoint has yet to cover.
    closed: Mutex<Vec<SessionId>>,
    /// Closed sessions whose log a checkpoint covers: files to delete.
    covered: Mutex<VecDeque<CoveredLog>>,
    policy: ReplicationGatePolicy,
    defer_persist: bool,
}

/// Releases the unpublished hold when the commit path returns, including `?`.
#[must_use]
pub struct UnpublishedHold<'a> {
    store: &'a SessionWalStore,
    session: SessionId,
}

impl Drop for UnpublishedHold<'_> {
    fn drop(&mut self) {
        self.store.release_unpublished(self.session);
    }
}

impl SessionWalStore {
    pub fn open(root: impl Root, policy: ReplicationGatePolicy) -> Arc<Self> {
        let _ = fs::create_dir_all(root.path().join("sessions"));
        let store = Arc::new(Self {
            root: DbRoot::of(&root),
            retirements: RwLock::new(BTreeMap::new()),
            quarantined: Mutex::new(BTreeMap::new()),
            torn: Mutex::new(BTreeMap::new()),
            live: Mutex::new(BTreeSet::new()),
            writers: Mutex::new(BTreeMap::new()),
            held: Mutex::new(BTreeSet::new()),
            retain_wal: Mutex::new(BTreeSet::new()),
            closed: Mutex::new(Vec::new()),
            covered: Mutex::new(VecDeque::new()),
            policy,
            defer_persist: policy == ReplicationGatePolicy::NotApplicable,
        });
        store.load_retirements();
        store
    }

    pub fn root(&self) -> &DbRoot {
        &self.root
    }

    pub fn policy(&self) -> ReplicationGatePolicy {
        self.policy
    }

    fn load_retirements(&self) {
        let dir = self.root.path().join("sessions");
        let Ok(entries) = fs::read_dir(&dir) else {
            return;
        };
        let mut map = unwrap_write(&self.retirements);
        for entry in entries.flatten() {
            let name = entry.file_name();
            let text = name.to_string_lossy();
            let Some(stem) = text.strip_suffix(".retire") else {
                continue;
            };
            let Ok(id) = stem.parse::<u32>() else {
                continue;
            };
            let Ok(bytes) = sealed::read_whole(&self.root, &entry.path()) else {
                continue;
            };
            let record = SessionWalRetirement::decode(&bytes).unwrap_or_default();
            map.insert(id, Arc::new(Mutex::new(record)));
        }
    }

    pub fn retirement_handle(&self, session: SessionId) -> Arc<Mutex<SessionWalRetirement>> {
        if let Some(existing) = unwrap_read(&self.retirements).get(&session.0).cloned() {
            return existing;
        }
        let mut map = unwrap_write(&self.retirements);
        map.entry(session.0)
            .or_insert_with(|| Arc::new(Mutex::new(SessionWalRetirement::default())))
            .clone()
    }

    pub fn mark_sealed(&self, session: SessionId, through: RevisionId) -> io::Result<()> {
        self.mark(session, |record| record.sealed = Some(through))
    }

    pub fn mark_replication(&self, session: SessionId, through: RevisionId) -> io::Result<()> {
        self.mark(session, |record| record.replication = Some(through))
    }

    pub fn mark_collision(&self, session: SessionId, through: RevisionId) -> io::Result<()> {
        self.mark(session, |record| record.collision = Some(through))
    }

    fn mark(
        &self,
        session: SessionId,
        update: impl FnOnce(&mut SessionWalRetirement),
    ) -> io::Result<()> {
        let handle = self.retirement_handle(session);
        let mut record = unwrap_lock(&handle);
        update(&mut record);
        if self.defer_persist {
            Ok(())
        } else {
            self.persist(session, &record)
        }
    }

    pub fn persist_markers(&self) -> io::Result<()> {
        if self.policy == ReplicationGatePolicy::NotApplicable {
            // Embedded recovery never reads a marker: `gc_finished_logs`
            // drops every finished log whatever its marker says. Writing one
            // per session at each checkpoint cost two fsyncs and a rename,
            // then a third to delete it, for every session a checkpoint
            // retired (feedback F-1 and F-11 with a session per command).
            return Ok(());
        }
        let handles: Vec<(u32, Arc<Mutex<SessionWalRetirement>>)> = unwrap_read(&self.retirements)
            .iter()
            .map(|(id, handle)| (*id, Arc::clone(handle)))
            .collect();
        for (id, handle) in handles {
            let record = unwrap_lock(&handle);
            self.persist(SessionId(id), &record)?;
        }
        Ok(())
    }

    pub fn register_writer(
        &self,
        session: SessionId,
        writer: std::sync::Weak<Mutex<Option<SessionWalWriter>>>,
    ) {
        unwrap_lock(&self.writers).insert(session.0, writer);
    }

    pub fn hold_unpublished(&self, session: SessionId) -> UnpublishedHold<'_> {
        unwrap_lock(&self.held).insert(session.0);
        UnpublishedHold {
            store: self,
            session,
        }
    }

    fn release_unpublished(&self, session: SessionId) {
        unwrap_lock(&self.held).remove(&session.0);
    }

    fn is_held(&self, session: SessionId) -> bool {
        unwrap_lock(&self.held).contains(&session.0)
    }

    /// Keep this session's WAL across checkpoint until reopen recovers it.
    pub fn retain_wal(&self, session: SessionId) {
        unwrap_lock(&self.retain_wal).insert(session.0);
    }

    fn is_retained(&self, session: SessionId) -> bool {
        unwrap_lock(&self.retain_wal).contains(&session.0)
    }

    /// Session logs that hold what nothing else does: commits that are
    /// durable and not published, and logs that could not be read.
    pub(crate) fn kept_logs(&self) -> std::collections::BTreeSet<u32> {
        let mut kept: std::collections::BTreeSet<u32> = self.quarantined().into_keys().collect();
        kept.extend(unwrap_lock(&self.retain_wal).iter());
        kept.extend(unwrap_lock(&self.held).iter());
        kept
    }

    /// Test-only: whether `session` still holds the unpublished guard.
    #[cfg(feature = "fault-injection")]
    #[doc(hidden)]
    pub fn testing_is_held(&self, session: SessionId) -> bool {
        self.is_held(session)
    }

    /// Every session log writer still alive, by session id.
    pub fn live_writers(&self) -> Vec<(u32, Arc<Mutex<Option<SessionWalWriter>>>)> {
        unwrap_lock(&self.writers)
            .iter()
            .filter_map(|(id, writer)| writer.upgrade().map(|writer| (*id, writer)))
            .collect()
    }

    pub fn truncate_live_wals(&self) -> io::Result<()> {
        // Sessions that closed leave a dead entry each.
        unwrap_lock(&self.writers).retain(|_, writer| writer.strong_count() > 0);
        for (id, writer) in self.live_writers() {
            if self.is_held(SessionId(id)) || self.is_retained(SessionId(id)) {
                continue;
            }
            let mut slot = unwrap_lock(&writer);
            if let Some(writer) = slot.as_mut() {
                writer.truncate_committed_keep_pending()?;
            }
        }
        Ok(())
    }

    pub(crate) fn persist(
        &self,
        session: SessionId,
        record: &SessionWalRetirement,
    ) -> io::Result<()> {
        sealed::write_whole(
            &self.root,
            &retirement_path(&self.root, session),
            &record.encode(),
        )
    }

    pub fn defer_persist(&self) -> bool {
        self.defer_persist
    }

    pub fn mark_live(&self, session: SessionId) {
        unwrap_lock(&self.live).insert(session.0);
    }

    pub fn mark_idle(&self, session: SessionId) {
        unwrap_lock(&self.live).remove(&session.0);
    }

    /// `session` closed and its log stays, until a checkpoint covers it.
    pub(crate) fn note_closed(&self, session: SessionId) {
        if self.defer_persist {
            unwrap_lock(&self.closed).push(session);
        }
    }

    pub fn is_live(&self, session: SessionId) -> bool {
        unwrap_lock(&self.live).contains(&session.0)
    }

    pub fn wal_exists(&self, session: SessionId) -> bool {
        wal_path(&self.root, session).exists()
    }

    pub fn remove_retire_marker(&self, session: SessionId) -> io::Result<()> {
        crate::fsio::remove_file(&retirement_path(&self.root, session))?;
        unwrap_write(&self.retirements).remove(&session.0);
        Ok(())
    }

    pub fn remove_log_files(&self, session: SessionId) -> io::Result<()> {
        crate::fsio::remove_file(&wal_path(&self.root, session))?;
        self.remove_retire_marker(session)
    }

    /// [`Self::remove_log_files`] without the directory fsync; the caller
    /// syncs `sessions/` once for the whole sweep. Only for logs whose
    /// claims a checkpoint already made durable on the shards, so an unlink
    /// lost to a crash leaves a log recovery replays and drops again.
    fn remove_log_files_unsynced(&self, session: SessionId) -> io::Result<bool> {
        let mut removed = false;
        for path in [
            wal_path(&self.root, session),
            retirement_path(&self.root, session),
        ] {
            match fs::remove_file(&path) {
                Ok(()) => removed = true,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
        unwrap_write(&self.retirements).remove(&session.0);
        Ok(removed)
    }

    /// Delete the session WAL when every gate covers `highest`.
    ///
    /// A live writer still owns the file, so retirement waits until that
    /// handle is closed. The matching `.retire` marker is removed with the WAL.
    pub fn try_retire(&self, session: SessionId) -> io::Result<bool> {
        if self.is_live(session) {
            return Ok(false);
        }
        let Some(handle) = unwrap_read(&self.retirements).get(&session.0).cloned() else {
            return Ok(false);
        };
        let record = unwrap_lock(&handle);
        if !record.eligible(self.policy) {
            return Ok(false);
        }
        drop(record);
        let removed = crate::fsio::remove_file(&wal_path(&self.root, session))?;
        self.remove_retire_marker(session)?;
        Ok(removed)
    }

    /// A checkpoint is written: the logs closed so far are covered by it.
    /// Called with the commit gate held, so it only moves ids. The files go
    /// afterwards, in [`Self::drop_covered_logs`] (D-050-77).
    pub(crate) fn cover_closed_logs(&self) {
        let closed = std::mem::take(&mut *unwrap_lock(&self.closed));
        let covered = closed.into_iter().map(|session| CoveredLog {
            session,
            check: None,
        });
        unwrap_lock(&self.covered).extend(covered);
    }

    /// Delete up to `limit` logs a checkpoint covers, reading about `budget`
    /// bytes of them at most. A log is read before it is deleted, and one of
    /// a large load takes long, so a commit reads a part and the next ones
    /// read on. A crash before that leaves them to recovery, which finds their
    /// claims on the shards and deletes them.
    pub(crate) fn drop_covered_logs(&self, limit: usize, mut budget: u64) -> io::Result<()> {
        let mut removed_any = false;
        for _ in 0..limit {
            let Some(mut log) = unwrap_lock(&self.covered).pop_front() else {
                break;
            };
            match self.drop_covered_log(&mut log, &mut budget) {
                Ok(Some(removed)) => removed_any |= removed,
                Ok(None) => {
                    unwrap_lock(&self.covered).push_front(log);
                    break;
                }
                Err(err) => {
                    log.check = None;
                    unwrap_lock(&self.covered).push_back(log);
                    return Err(err);
                }
            }
        }
        if removed_any && limit == usize::MAX {
            crate::fsio::sync_dir(&self.root.path().join("sessions"))?;
        }
        Ok(())
    }

    /// Delete `log` unless reopen needs it: a commit in it is not on the
    /// shards, or claims after its last intent are to be reported
    /// (`InterruptedSessionIntent`). One that cannot be read is kept. `None`
    /// when `budget` ran out before its end.
    fn drop_covered_log(&self, log: &mut CoveredLog, budget: &mut u64) -> io::Result<Option<bool>> {
        let session = log.session;
        if self.is_retained(session) {
            return Ok(Some(false));
        }
        let mut check = match log.check.take() {
            Some(check) => check,
            None => LogCheck::open(&self.root, session)?,
        };
        let committed = check.read(budget).map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("session {} wal unreadable during gc: {err}", session.0),
            )
        })?;
        match committed {
            None => {
                log.check = Some(check);
                Ok(None)
            }
            Some(false) => Ok(Some(false)),
            Some(true) => {
                // Windows does not delete an open file.
                drop(check);
                self.remove_log_files_unsynced(session).map(Some)
            }
        }
    }

    /// After recovery, drop finished logs. Quarantined files stay.
    ///
    /// Embedded (`NotApplicable`) recovery has already copied committed claims
    /// onto the shards, so leftover 0.5.0 WALs and their markers can go.
    /// `Required` keeps a WAL until the replication gate covers it.
    pub fn gc_finished_logs(&self) -> io::Result<()> {
        let dir = self.root.path().join("sessions");
        if !dir.exists() {
            return Ok(());
        }
        let quarantined = self.quarantined();
        let mut wal_ids = BTreeSet::new();
        let mut retire_ids = BTreeSet::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let text = name.to_string_lossy();
            if let Some(stem) = text.strip_suffix(".wal") {
                if let Ok(id) = stem.parse::<u32>() {
                    wal_ids.insert(id);
                }
            } else if let Some(stem) = text.strip_suffix(".retire") {
                if let Ok(id) = stem.parse::<u32>() {
                    retire_ids.insert(id);
                }
            }
        }
        for id in wal_ids {
            if quarantined.contains_key(&id) {
                continue;
            }
            let session = SessionId(id);
            if self.is_live(session) || self.is_held(session) || self.is_retained(session) {
                continue;
            }
            let keep = match self.policy {
                ReplicationGatePolicy::NotApplicable => false,
                ReplicationGatePolicy::Required => {
                    let handle = self.retirement_handle(session);
                    let record = unwrap_lock(&handle);
                    !record.eligible(self.policy)
                }
            };
            if keep {
                continue;
            }
            let _ = self.remove_log_files(session);
        }
        for id in retire_ids {
            if quarantined.contains_key(&id) {
                continue;
            }
            let session = SessionId(id);
            if !self.wal_exists(session) {
                let _ = self.remove_retire_marker(session);
            }
        }
        Ok(())
    }

    /// Recovery replayed `session` up to a torn frame (H4).
    pub fn note_torn(&self, session: SessionId, message: impl Into<String>) {
        unwrap_lock(&self.torn).insert(session.0, message.into());
    }

    pub fn torn(&self) -> BTreeMap<u32, String> {
        unwrap_lock(&self.torn).clone()
    }

    pub fn quarantine(&self, session: SessionId, message: impl Into<String>) {
        unwrap_lock(&self.quarantined).insert(session.0, message.into());
    }

    pub fn quarantined(&self) -> BTreeMap<u32, String> {
        unwrap_lock(&self.quarantined).clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retirement_needs_sealed_and_collision_and_not_a_third_mark_when_embedded() {
        let record = SessionWalRetirement {
            highest: RevisionId::legacy(4),
            sealed: None,
            replication: None,
            collision: None,
        };
        assert!(!record.eligible(ReplicationGatePolicy::NotApplicable));
        let ready = SessionWalRetirement {
            highest: RevisionId::legacy(4),
            sealed: Some(RevisionId::legacy(4)),
            replication: None,
            collision: Some(RevisionId::legacy(4)),
        };
        assert!(ready.eligible(ReplicationGatePolicy::NotApplicable));
        assert!(!ready.eligible(ReplicationGatePolicy::Required));
    }
}
