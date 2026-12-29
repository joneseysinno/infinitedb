//! Replicas and the writers they carry (CF2, D-050-62).
//!
//! A session id is a local 32-bit counter: session 5 on one replica and
//! session 5 on another are different writers. So claims never cross
//! replicas with their session ids taken at face value. Each database has a
//! random [`ReplicaId`], minted once. A batch sent to another replica,
//! [`ImportBatch`], carries a writer table that names, for every session the
//! batch mentions, the replica and session that really wrote it.
//!
//! The importing database keeps a persistent map from local sessions it
//! minted to the writers they stand for, and re-stamps every revision in the
//! batch through it: the claim's own, and every revision the claim points
//! at. The claim keeps where it was first written in its [`ClaimOrigin`]
//! extension. Claims are recognised by their writer's own numbering, so one
//! that arrives twice, or by two paths, is stored once, and a claim of this
//! replica's own coming back home is the one already here.
//!
//! A finished session is admitted in full by every later cut (D-050-45), so
//! nothing may be added to one. Each import therefore mints a new session
//! for every writer it brings new claims of (D-050-65).

use crate::sealed::Root;
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::PathBuf;

use crate::claim::{Claim, ClaimOrigin, RevisionUse};
use crate::claim_order::ClaimOrder;
use crate::engine_error::EngineError;
use crate::hlc::{HlcStamp, SessionId};
use crate::ids::{NodeId, RevisionId};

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
/// Every writer has one local session.
const VERSION_ONE_EACH: u8 = 1;
/// A writer may have several (D-050-65). Same layout.
const VERSION_SEVERAL: u8 = 2;

/// Which writer each local session minted by an import stands for. A writer
/// has one session per import that brought new claims of it (D-050-65).
/// Saved whole at `meta/writers.bin` before any claim that needs a new
/// entry is written.
#[derive(Debug, Default)]
pub(crate) struct WriterMap {
    /// Oldest first.
    to_local: HashMap<Writer, Vec<SessionId>>,
    to_writer: HashMap<SessionId, Writer>,
}

impl WriterMap {
    pub(crate) fn path(root: &(impl Root + ?Sized)) -> PathBuf {
        root.path().join("meta").join("writers.bin")
    }

    pub(crate) fn load(root: &(impl Root + ?Sized)) -> io::Result<Self> {
        let bytes = match crate::format::read_state(root, &Self::path(root)) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(err) => return Err(err),
        };
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "meta/writers.bin is corrupt");
        if bytes.len() < 13 || &bytes[..4] != MAGIC {
            return Err(bad());
        }
        let version = bytes[4];
        if version != VERSION_ONE_EACH && version != VERSION_SEVERAL {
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
            let again = map.to_local.contains_key(&writer);
            if map.to_writer.contains_key(&local) || (again && version == VERSION_ONE_EACH) {
                return Err(bad());
            }
            map.insert(writer, local);
        }
        Ok(map)
    }

    pub(crate) fn save(&self, root: &(impl Root + ?Sized)) -> io::Result<()> {
        let mut entries: Vec<(&Writer, &SessionId)> = self
            .to_local
            .iter()
            .flat_map(|(writer, locals)| locals.iter().map(move |local| (writer, local)))
            .collect();
        // Session ids only grow, so this keeps each writer's oldest first.
        entries.sort();
        let version = if self.to_local.values().all(|locals| locals.len() == 1) {
            VERSION_ONE_EACH
        } else {
            VERSION_SEVERAL
        };
        let mut out = Vec::with_capacity(13 + entries.len() * 24);
        out.extend_from_slice(MAGIC);
        out.push(version);
        out.extend_from_slice(&(entries.len() as u64).to_le_bytes());
        for (writer, local) in entries {
            out.extend_from_slice(&writer.replica.0.to_le_bytes());
            out.extend_from_slice(&writer.session.0.to_le_bytes());
            out.extend_from_slice(&local.0.to_le_bytes());
        }
        crate::format::write_state(root, &Self::path(root), &out)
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

    pub(crate) fn insert(&mut self, writer: Writer, local: SessionId) {
        self.to_local.entry(writer).or_default().push(local);
        self.to_writer.insert(local, writer);
    }
}

/// A revision as its writer numbered it, the same on every replica. The
/// writer is `None` for a session 0 revision, which imports leave alone.
type TrueRevision = (Option<Writer>, RevisionId);

fn true_revision(
    revision: RevisionId,
    writer_of: &mut impl FnMut(SessionId) -> Result<Writer, EngineError>,
) -> Result<TrueRevision, EngineError> {
    if revision.is_global_legacy() {
        return Ok((None, revision));
    }
    let writer = writer_of(SessionId(revision.session()))?;
    Ok((Some(writer), restamp(revision, writer.session)))
}

/// What `claim` says in a form every replica computes the same way: each
/// revision in its writer's numbering, and those writers in order.
fn true_form(
    claim: &Claim,
    writer_of: &mut impl FnMut(SessionId) -> Result<Writer, EngineError>,
) -> Result<(Claim, Vec<Option<Writer>>), EngineError> {
    let mut writers = Vec::new();
    let claim = claim.clone().map_revisions(|revision| {
        let (writer, revision) = true_revision(revision, writer_of)?;
        writers.push(writer);
        Ok::<_, EngineError>(revision)
    })?;
    Ok((claim.with_origin(None), writers))
}

pub(crate) fn replica_path(root: &(impl Root + ?Sized)) -> PathBuf {
    root.path().join("meta").join("replica_id.bin")
}

/// This database's replica id, if it has one yet.
pub(crate) fn load_replica(root: &(impl Root + ?Sized)) -> io::Result<Option<ReplicaId>> {
    match crate::format::read_state(root, &replica_path(root)) {
        Ok(bytes) => {
            let bytes: [u8; 16] = bytes.as_slice().try_into().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "meta/replica_id.bin is corrupt")
            })?;
            Ok(Some(ReplicaId(u128::from_le_bytes(bytes))))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// This database's replica id, minting and saving it the first time.
pub(crate) fn load_or_mint_replica(root: &(impl Root + ?Sized)) -> io::Result<ReplicaId> {
    if let Some(id) = load_replica(root)? {
        return Ok(id);
    }
    let id = ReplicaId::random();
    crate::format::write_state(root, &replica_path(root), &id.0.to_le_bytes())?;
    Ok(id)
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
    pub fn replica_id(&self) -> Result<ReplicaId, EngineError> {
        let mut slot = crate::lock_audit::unwrap_lock(&self.replica);
        if let Some(id) = *slot {
            return Ok(id);
        }
        let id = load_or_mint_replica(&self.root)?;
        self.claim_order.set_here(id);
        *slot = Some(id);
        Ok(id)
    }

    /// Which of this database's revisions is newer, answered as every
    /// database with the same claims answers it (D-050-93). A
    /// [`RevisionId`]'s own order is not that: it ends in a session number
    /// that is this database's alone.
    pub fn claim_order(&self) -> ClaimOrder {
        self.claim_order.clone()
    }

    fn with_writers<T>(
        &self,
        f: impl FnOnce(&mut WriterMap) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        f(&mut crate::lock_audit::unwrap_lock(&self.writers))
    }

    /// Who really wrote revisions in local session `session`: a foreign
    /// writer this database imported from, or this replica itself.
    pub fn writer_of(&self, session: SessionId) -> Result<Writer, EngineError> {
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
    pub fn export_batch(&self, claims: Vec<Claim>) -> Result<ImportBatch, EngineError> {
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
    /// batch is re-stamped into a local session that stands for its true
    /// writer, and each claim records its origin. A claim already stored is
    /// skipped, whichever import or writer path brought it, so a re-sent
    /// batch is a no-op; a different claim under a stored claim's id and
    /// true revision is [`EngineError::TwinRevision`], and nothing is
    /// written on an error.
    ///
    /// The claims that are new here go into sessions minted for this import
    /// (D-050-65). So no cut or feed cursor taken before it covers them, and
    /// one taken while it runs covers all of them or none.
    pub fn import_batch(&self, batch: ImportBatch) -> Result<(), EngineError> {
        if batch.claims.is_empty() {
            return Ok(());
        }
        let here = self.replica_id()?;
        let _import = crate::lock_audit::unwrap_lock(&self.import_gate);
        let mut sessions = std::collections::BTreeSet::new();
        for claim in &batch.claims {
            crate::validate::check_envelope(claim)?;
            sessions_of(claim, &mut sessions);
        }
        // The local sessions that may hold claims of each writer named.
        let mut locals: HashMap<Writer, Vec<SessionId>> = HashMap::new();
        for session in &sessions {
            let writer = *batch
                .writers
                .get(session)
                .ok_or(EngineError::UnknownWriter { session: *session })?;
            locals.insert(writer, self.locals_of(writer)?);
        }
        let mut sent_by = |session: SessionId| Ok(batch.writers[&session]);

        // Which claims are new, by id and true revision.
        let mut incoming: HashMap<(NodeId, TrueRevision), Claim> = HashMap::new();
        let mut order = Vec::with_capacity(batch.claims.len());
        for claim in batch.claims {
            let key = (claim.id(), true_revision(claim.revision(), &mut sent_by)?);
            if let Some(earlier) = incoming.get(&key) {
                if true_form(earlier, &mut sent_by)? != true_form(&claim, &mut sent_by)? {
                    return Err(EngineError::TwinRevision {
                        id: claim.id(),
                        revision: claim.revision(),
                    });
                }
                continue;
            }
            order.push(key);
            incoming.insert(key, claim);
        }
        let mut stored_writers: HashMap<SessionId, Writer> = HashMap::new();
        let mut stored_by = |session: SessionId| -> Result<Writer, EngineError> {
            if let Some(writer) = stored_writers.get(&session) {
                return Ok(*writer);
            }
            let writer = self.writer_of(session)?;
            stored_writers.insert(session, writer);
            Ok(writer)
        };
        let ids: std::collections::BTreeSet<NodeId> = order
            .iter()
            .filter(|(_, (writer, _))| writer.is_none_or(|writer| !locals[&writer].is_empty()))
            .map(|(id, _)| *id)
            .collect();
        // Where the batch's claims that are already here are stored.
        let mut stored_at: HashMap<(NodeId, TrueRevision), RevisionId> = HashMap::new();
        for id in ids {
            for stored in self.claims_for(id) {
                let key = (id, true_revision(stored.revision(), &mut stored_by)?);
                let Some(claim) = incoming.get(&key) else {
                    continue;
                };
                if true_form(&stored, &mut stored_by)? != true_form(claim, &mut sent_by)? {
                    return Err(EngineError::TwinRevision {
                        id,
                        revision: stored.revision(),
                    });
                }
                stored_at.insert(key, stored.revision());
            }
        }
        order.retain(|key| !stored_at.contains_key(key));
        if order.is_empty() {
            return Ok(());
        }

        // One fresh session per writer with a new claim. A writer that new
        // claims only point at needs one too if it has none.
        let mut landing: BTreeMap<Writer, SessionId> = BTreeMap::new();
        let mut wanted: std::collections::BTreeSet<Writer> = order
            .iter()
            .filter_map(|(_, (writer, _))| *writer)
            .collect();
        let mut pointed_at = std::collections::BTreeSet::new();
        for key in &order {
            sessions_of(&incoming[key], &mut pointed_at);
        }
        for session in pointed_at {
            let writer = sent_by(session)?;
            if locals[&writer].is_empty() {
                wanted.insert(writer);
            }
        }
        let minted = wanted.into_iter().try_for_each(|writer| {
            let (fresh, _) = self.watermarks.mint_session()?;
            landing.insert(writer, fresh);
            Ok::<_, EngineError>(())
        });
        let fresh: Vec<SessionId> = landing.values().copied().collect();
        let written = minted.and_then(|()| {
            let mut claims = Vec::with_capacity(order.len());
            for key in &order {
                let claim = incoming[key].clone();
                let original = claim.revision();
                let (own_writer, _) = key.1;
                let origin = match own_writer {
                    None => claim.origin(),
                    Some(writer) => origin_for(original, writer, here),
                };
                let restamped = claim.map_revisions_by_use(|used, revision| {
                    let truth = true_revision(revision, &mut sent_by)?;
                    let (Some(writer), _) = truth else {
                        return Ok(revision);
                    };
                    let known = &locals[&writer];
                    let session = match used {
                        RevisionUse::Own => landing[&writer],
                        // A bound in the claim's own order moves with it.
                        RevisionUse::Bound if own_writer == Some(writer) => landing[&writer],
                        RevisionUse::Of(node) if incoming.contains_key(&(node, truth)) => {
                            match stored_at.get(&(node, truth)) {
                                Some(at) => return Ok(*at),
                                None => landing[&writer],
                            }
                        }
                        // With one session, that is where it is or would be.
                        RevisionUse::Of(node) if known.len() > 1 => {
                            match self.stored_revision(node, truth, known)? {
                                Some(at) => return Ok(at),
                                None => known[0],
                            }
                        }
                        RevisionUse::Of(_) | RevisionUse::Bound => {
                            known.first().copied().unwrap_or_else(|| landing[&writer])
                        }
                    };
                    Ok::<_, EngineError>(restamp(revision, session))
                })?;
                claims.push(restamped.with_origin(origin));
            }
            self.with_writers(|map| {
                for (writer, session) in &landing {
                    map.insert(*writer, *session);
                }
                map.save(&self.root)?;
                self.claim_order.note_imported(&landing);
                Ok(())
            })?;
            Ok(claims)
        });
        match written {
            Ok(claims) => self.publish_import(claims, &fresh),
            Err(err) => {
                let unused: Vec<_> = fresh.iter().map(|s| (*s, RevisionId::ZERO)).collect();
                self.watermarks.fold_imported(&unused);
                Err(err)
            }
        }
    }

    /// Every local session that may hold claims of `writer`, the one to
    /// name when a revision of it is not stored first.
    fn locals_of(&self, writer: Writer) -> Result<Vec<SessionId>, EngineError> {
        let own = (writer.replica == self.replica_id()?).then_some(writer.session);
        self.with_writers(|map| {
            Ok(own
                .into_iter()
                .chain(map.locals(&writer).iter().copied())
                .collect())
        })
    }

    /// The local revision of the stored claim of `node` whose true revision
    /// is `truth`, looking in its writer's local sessions `locals`.
    fn stored_revision(
        &self,
        node: NodeId,
        truth: TrueRevision,
        locals: &[SessionId],
    ) -> Result<Option<RevisionId>, EngineError> {
        Ok(self
            .claims_for(node)
            .iter()
            .map(Claim::revision)
            .find(|stored| {
                locals.contains(&SessionId(stored.session()))
                    && truth
                        .0
                        .is_some_and(|writer| restamp(*stored, writer.session) == truth.1)
            }))
    }

    /// The stored revision of `node` that `revision` names: itself when it
    /// is stored, else the same writer's same revision under another of its
    /// local sessions, else `None`.
    ///
    /// A reference (an input pin, an endpoint pin, a headstone) that was
    /// imported before the claim it points at keeps the local session its
    /// writer had then, and the claim arrives in a newer one. Look such a
    /// reference up here instead of comparing revisions (D-050-65).
    pub fn locate_revision(
        &self,
        node: NodeId,
        revision: RevisionId,
    ) -> Result<Option<RevisionId>, EngineError> {
        if revision.is_global_legacy() {
            let mut stored = self.claims_for(node).into_iter();
            return Ok(stored
                .any(|claim| claim.revision() == revision)
                .then_some(revision));
        }
        let truth = true_revision(revision, &mut |session| self.writer_of(session))?;
        let writer = truth.0.expect("not a session 0 revision");
        self.stored_revision(node, truth, &self.locals_of(writer)?)
    }

    /// The claim as its writer wrote it: every revision back in the
    /// writer's own session numbering and no origin. Signatures cover a
    /// related form, [`Self::signing_bytes`].
    pub fn origin_form(&self, claim: &Claim) -> Result<Claim, EngineError> {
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
