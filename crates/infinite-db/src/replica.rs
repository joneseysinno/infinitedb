//! Replicas and the writers they carry (CF2, D-050-62).
//!
//! A session id is a local 32-bit counter: session 5 on one replica and
//! session 5 on another are different writers. So claims never cross
//! replicas with their session ids taken at face value. Each database has a
//! random [`ReplicaId`], minted once. A batch sent to another replica,
//! [`ImportBatch`], carries a writer table that names, for every session the
//! batch mentions, the replica and session that really wrote it.
//!
//! The importing database keeps a persistent map from each foreign writer to
//! one local session it minted for that writer, and re-stamps every revision
//! in the batch through it: the claim's own, and every revision the claim
//! points at. The claim keeps where it was first written in its
//! [`ClaimOrigin`] extension. So a writer reached through two paths lands on
//! one local session, the same claim arriving twice is the same bytes (a
//! no-op), and a claim of this replica's own coming back home gets its own
//! stamp back.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::{Path, PathBuf};

use crate::claim::{Claim, ClaimOrigin};
use crate::hlc::{HlcStamp, SessionId};
use crate::ids::RevisionId;

/// One database, wherever its copies go. Random, minted at first use and
/// never changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ReplicaId(pub u128);

impl ReplicaId {
    pub fn random() -> Self {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).expect("operating system random source");
        Self(u128::from_le_bytes(bytes))
    }
}

/// Who really wrote a revision: a session of a replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Writer {
    pub replica: ReplicaId,
    pub session: SessionId,
}

/// Claims on their way between replicas. `writers` names the true writer
/// of every session the claims mention, in the sender's numbering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportBatch {
    pub source: ReplicaId,
    pub writers: BTreeMap<SessionId, Writer>,
    pub claims: Vec<Claim>,
}

/// Re-stamp `revision` into `session`, keeping its time and sequence.
pub(crate) fn restamp(revision: RevisionId, session: SessionId) -> RevisionId {
    let stamp = revision.stamp();
    RevisionId::from_stamp(HlcStamp {
        session: session.0,
        ..stamp
    })
}

const MAGIC: &[u8; 4] = b"IDWM";
const VERSION: u8 = 1;

/// Foreign writer to local session, both ways. Saved whole at
/// `meta/writers.bin` before any claim that needs a new entry is written.
#[derive(Debug, Default)]
pub(crate) struct WriterMap {
    to_local: HashMap<Writer, SessionId>,
    to_writer: HashMap<SessionId, Writer>,
}

impl WriterMap {
    pub(crate) fn path(root: &Path) -> PathBuf {
        root.join("meta").join("writers.bin")
    }

    pub(crate) fn load(root: &Path) -> io::Result<Self> {
        let bytes = match std::fs::read(Self::path(root)) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(err) => return Err(err),
        };
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "meta/writers.bin is corrupt");
        if bytes.len() < 13 || &bytes[..4] != MAGIC || bytes[4] != VERSION {
            return Err(bad());
        }
        let count = u64::from_le_bytes(bytes[5..13].try_into().expect("8")) as usize;
        let body = &bytes[13..];
        if body.len() != count.checked_mul(24).ok_or_else(bad)? {
            return Err(bad());
        }
        let mut map = Self::default();
        for entry in body.chunks_exact(24) {
            let writer = Writer {
                replica: ReplicaId(u128::from_le_bytes(entry[..16].try_into().expect("16"))),
                session: SessionId(u32::from_le_bytes(entry[16..20].try_into().expect("4"))),
            };
            let local = SessionId(u32::from_le_bytes(entry[20..24].try_into().expect("4")));
            if map.to_local.insert(writer, local).is_some()
                || map.to_writer.insert(local, writer).is_some()
            {
                return Err(bad());
            }
        }
        Ok(map)
    }

    pub(crate) fn save(&self, root: &Path) -> io::Result<()> {
        let mut entries: Vec<(&Writer, &SessionId)> = self.to_local.iter().collect();
        entries.sort();
        let mut out = Vec::with_capacity(13 + entries.len() * 24);
        out.extend_from_slice(MAGIC);
        out.push(VERSION);
        out.extend_from_slice(&(entries.len() as u64).to_le_bytes());
        for (writer, local) in entries {
            out.extend_from_slice(&writer.replica.0.to_le_bytes());
            out.extend_from_slice(&writer.session.0.to_le_bytes());
            out.extend_from_slice(&local.0.to_le_bytes());
        }
        crate::fsio::write_atomic(&Self::path(root), &out)
    }

    pub(crate) fn local(&self, writer: &Writer) -> Option<SessionId> {
        self.to_local.get(writer).copied()
    }

    pub(crate) fn writer(&self, local: SessionId) -> Option<Writer> {
        self.to_writer.get(&local).copied()
    }

    pub(crate) fn insert(&mut self, writer: Writer, local: SessionId) {
        self.to_local.insert(writer, local);
        self.to_writer.insert(local, writer);
    }
}

pub(crate) fn replica_path(root: &Path) -> PathBuf {
    root.join("meta").join("replica_id.bin")
}

/// This database's replica id, minting and saving it the first time.
pub(crate) fn load_or_mint_replica(root: &Path) -> io::Result<ReplicaId> {
    match std::fs::read(replica_path(root)) {
        Ok(bytes) => {
            let bytes: [u8; 16] = bytes.as_slice().try_into().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "meta/replica_id.bin is corrupt")
            })?;
            Ok(ReplicaId(u128::from_le_bytes(bytes)))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            let id = ReplicaId::random();
            crate::fsio::write_atomic(&replica_path(root), &id.0.to_le_bytes())?;
            Ok(id)
        }
        Err(err) => Err(err),
    }
}

/// Every session a claim's revisions name, legacy session 0 aside.
pub(crate) fn sessions_of(claim: &Claim, out: &mut std::collections::BTreeSet<SessionId>) {
    let _ = claim.clone().map_revisions(|revision| {
        if !revision.is_global_legacy() {
            out.insert(SessionId(revision.session()));
        }
        Ok::<_, std::convert::Infallible>(revision)
    });
}

/// The origin an imported claim keeps: its writer and its stamp in that
/// writer's own numbering. `None` for a claim of this replica's own.
pub(crate) fn origin_for(
    revision: RevisionId,
    writer: Writer,
    here: ReplicaId,
) -> Option<ClaimOrigin> {
    (writer.replica != here && !revision.is_global_legacy()).then(|| ClaimOrigin {
        origin: writer.replica.0,
        stamp: restamp(revision, writer.session),
    })
}

impl crate::write::Database {
    /// This database's replica id, minted and saved at first use.
    pub fn replica_id(&self) -> Result<ReplicaId, crate::engine_error::EngineError> {
        let mut slot = crate::lock_audit::unwrap_lock(&self.replica);
        if let Some(id) = *slot {
            return Ok(id);
        }
        let id = load_or_mint_replica(&self.root)?;
        *slot = Some(id);
        Ok(id)
    }

    fn with_writers<T>(
        &self,
        f: impl FnOnce(&mut WriterMap) -> Result<T, crate::engine_error::EngineError>,
    ) -> Result<T, crate::engine_error::EngineError> {
        let mut slot = crate::lock_audit::unwrap_lock(&self.writers);
        if slot.is_none() {
            *slot = Some(WriterMap::load(&self.root)?);
        }
        f(slot.as_mut().expect("loaded"))
    }

    /// Who really wrote revisions in local session `session`: a foreign
    /// writer this database imported from, or this replica itself.
    pub fn writer_of(
        &self,
        session: SessionId,
    ) -> Result<Writer, crate::engine_error::EngineError> {
        let here = self.replica_id()?;
        self.with_writers(|map| {
            Ok(map.writer(session).unwrap_or(Writer {
                replica: here,
                session,
            }))
        })
    }

    /// Package stored claims for another replica: the claims as stored,
    /// with a writer table for every session they mention.
    pub fn export_batch(
        &self,
        claims: Vec<Claim>,
    ) -> Result<ImportBatch, crate::engine_error::EngineError> {
        let here = self.replica_id()?;
        let mut sessions = std::collections::BTreeSet::new();
        for claim in &claims {
            sessions_of(claim, &mut sessions);
        }
        let writers = self.with_writers(|map| {
            Ok(sessions
                .into_iter()
                .map(|session| {
                    let writer = map.writer(session).unwrap_or(Writer {
                        replica: here,
                        session,
                    });
                    (session, writer)
                })
                .collect())
        })?;
        Ok(ImportBatch {
            source: here,
            writers,
            claims,
        })
    }

    /// Import claims from another replica (CF2). Every revision in the
    /// batch is re-stamped into a local session minted for its true writer,
    /// and each claim records its origin. A claim this replica wrote comes
    /// back under its own stamp. Then the batch is merged as
    /// [`Self::merge_claims`] merges: re-sent claims are a no-op, twins are
    /// refused, and nothing is written on an error.
    pub fn import_batch(&self, batch: ImportBatch) -> Result<(), crate::engine_error::EngineError> {
        use crate::engine_error::EngineError;
        if batch.claims.is_empty() {
            return Ok(());
        }
        let here = self.replica_id()?;
        let _import = crate::lock_audit::unwrap_lock(&self.import_gate);
        let mut sessions = std::collections::BTreeSet::new();
        for claim in &batch.claims {
            sessions_of(claim, &mut sessions);
        }
        // Each sender session to its local session, minting where needed.
        let mut local: HashMap<SessionId, SessionId> = HashMap::new();
        let mut owner: HashMap<SessionId, Writer> = HashMap::new();
        self.with_writers(|map| {
            let mut minted = false;
            for session in &sessions {
                let writer = *batch
                    .writers
                    .get(session)
                    .ok_or(EngineError::UnknownWriter { session: *session })?;
                let target = if writer.replica == here {
                    writer.session
                } else if let Some(found) = map.local(&writer) {
                    found
                } else {
                    let (fresh, _) = self.watermarks.mint_session()?;
                    // Nothing is outstanding on it: imported revisions in it
                    // are admitted in full, as any finished session's are.
                    self.watermarks.fold(fresh);
                    map.insert(writer, fresh);
                    minted = true;
                    fresh
                };
                local.insert(*session, target);
                owner.insert(*session, writer);
            }
            if minted {
                map.save(&self.root)?;
            }
            Ok(())
        })?;
        let mut claims = Vec::with_capacity(batch.claims.len());
        for claim in batch.claims {
            let original = claim.revision();
            let origin = if original.is_global_legacy() {
                claim.origin()
            } else {
                let writer = owner[&SessionId(original.session())];
                origin_for(original, writer, here)
            };
            let restamped = claim
                .map_revisions(|revision| {
                    if revision.is_global_legacy() {
                        return Ok::<_, std::convert::Infallible>(revision);
                    }
                    Ok(restamp(revision, local[&SessionId(revision.session())]))
                })
                .unwrap_or_else(|never| match never {});
            claims.push(restamped.with_origin(origin));
        }
        self.merge_claims_locked(claims)
    }

    /// The claim as its writer wrote it: every revision back in the
    /// writer's own session numbering and no origin. Signatures cover these
    /// bytes ([`crate::claim_codec::signing_bytes`] of this form).
    pub fn origin_form(&self, claim: &Claim) -> Result<Claim, crate::engine_error::EngineError> {
        self.with_writers(|map| {
            let mapped = claim
                .clone()
                .map_revisions(|revision| {
                    if revision.is_global_legacy() {
                        return Ok::<_, std::convert::Infallible>(revision);
                    }
                    Ok(match map.writer(SessionId(revision.session())) {
                        Some(writer) => restamp(revision, writer.session),
                        None => revision,
                    })
                })
                .unwrap_or_else(|never| match never {});
            Ok(mapped.with_origin(None))
        })
    }
}
