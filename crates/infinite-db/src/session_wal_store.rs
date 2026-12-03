//! Per-session WAL retirement.
//!
//! Three gates, unchanged from 0.4.1: sealed through the highest revision,
//! replication confirmed through it, and collision evaluation through it.
//! [`ReplicationGatePolicy::NotApplicable`] certifies replication on its own.
//! Each session's record sits behind that session's mutex. The map lock is
//! taken to find the record, not to append a claim.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

use crate::hlc::{HlcStamp, SessionId};
use crate::ids::RevisionId;
use crate::lock_audit::{unwrap_lock, unwrap_read, unwrap_write};
use crate::replication_gate::ReplicationGatePolicy;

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

fn retirement_path(root: &Path, session: SessionId) -> PathBuf {
    root.join("sessions").join(format!("{}.retire", session.0))
}

fn wal_path(root: &Path, session: SessionId) -> PathBuf {
    root.join("sessions").join(format!("{}.wal", session.0))
}

pub struct SessionWalStore {
    root: PathBuf,
    retirements: RwLock<BTreeMap<u32, Arc<Mutex<SessionWalRetirement>>>>,
    quarantined: Mutex<BTreeMap<u32, String>>,
    policy: ReplicationGatePolicy,
}

impl SessionWalStore {
    pub fn open(root: PathBuf, policy: ReplicationGatePolicy) -> Arc<Self> {
        let _ = fs::create_dir_all(root.join("sessions"));
        let store = Arc::new(Self {
            root,
            retirements: RwLock::new(BTreeMap::new()),
            quarantined: Mutex::new(BTreeMap::new()),
            policy,
        });
        store.load_retirements();
        store
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn policy(&self) -> ReplicationGatePolicy {
        self.policy
    }

    fn load_retirements(&self) {
        let dir = self.root.join("sessions");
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
            let Ok(bytes) = fs::read(entry.path()) else {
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
        self.persist(session, &record)
    }

    pub(crate) fn persist(
        &self,
        session: SessionId,
        record: &SessionWalRetirement,
    ) -> io::Result<()> {
        fs::create_dir_all(self.root.join("sessions"))?;
        fs::write(retirement_path(&self.root, session), record.encode())
    }

    /// Delete the session WAL when every gate covers `highest`.
    pub fn try_retire(&self, session: SessionId) -> io::Result<bool> {
        let Some(handle) = unwrap_read(&self.retirements).get(&session.0).cloned() else {
            return Ok(false);
        };
        let record = unwrap_lock(&handle);
        if !record.eligible(self.policy) {
            return Ok(false);
        }
        let path = wal_path(&self.root, session);
        if path.exists() {
            fs::remove_file(path)?;
            Ok(true)
        } else {
            Ok(false)
        }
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
