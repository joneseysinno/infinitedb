//! Write sessions, per-session watermarks, and version vectors.
//!
//! Transplanted from 0.4.1 `engine/session.rs`. The Hilbert key and the
//! derivation-bus sidecar are gone. A session holds its own clock, WAL writer,
//! and watermark. Minting a session id takes the counter lock; appending a
//! claim does not.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crate::claim::Claim;
use crate::engine_error::EngineError;
use crate::hlc::{GLOBAL_SESSION, SessionId};
use crate::hlc_clock::{ClockSkewError, HlcClock};
use crate::ids::RevisionId;
use crate::intent::{IntentCheckpoint, IntentOperationKind};
use crate::lock_audit::{unwrap_lock, unwrap_read, unwrap_write};
use crate::persisted_counters::{self, PersistedCounters};
use crate::session_wal::{HEADER_LEN, SessionWalWriter};
use crate::session_wal_store::{SessionWalRetirement, SessionWalStore};
use crate::timed_fast_path::DurabilityMedium;
use crate::watermark::{FailedRevision, RevisionRange, RevisionWatermark};

/// Proof that a session's pending group is durably stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableIntent {
    pub session: SessionId,
    pub medium: DurabilityMedium,
}

#[derive(Debug, Default)]
struct PendingIntentState {
    first: Option<RevisionId>,
    last: Option<RevisionId>,
    kind: Option<IntentOperationKind>,
    buffered: Vec<Claim>,
    wal_synced: bool,
    durability_medium: Option<DurabilityMedium>,
}

impl PendingIntentState {
    fn note(&mut self, claim: Claim, kind: IntentOperationKind) {
        if self.first.is_none() {
            self.first = Some(claim.revision());
            self.kind = Some(kind);
        }
        self.last = Some(claim.revision());
        self.wal_synced = false;
        self.durability_medium = None;
        self.buffered.push(claim);
    }

    fn mark_durable(&mut self, medium: DurabilityMedium) {
        self.wal_synced = true;
        self.durability_medium = Some(medium);
    }

    fn has_pending(&self) -> bool {
        !self.buffered.is_empty()
    }

    fn build_checkpoint(&self) -> Result<IntentCheckpoint, String> {
        let first = self
            .first
            .ok_or_else(|| "no pending session intent to commit".to_string())?;
        let last = self
            .last
            .ok_or_else(|| "no pending session intent to commit".to_string())?;
        let kind = self.kind.unwrap_or(IntentOperationKind::General);
        Ok(IntentCheckpoint::new(first, last, kind))
    }

    fn take_if_durable(&mut self) -> Result<(Vec<Claim>, DurabilityMedium), String> {
        if self.buffered.is_empty() {
            return Err("no pending session intent to commit".into());
        }
        if !self.wal_synced {
            return Err("session WAL must be synced before commit (call sync_session_wal)".into());
        }
        let medium = self
            .durability_medium
            .unwrap_or(DurabilityMedium::SessionWal);
        let buffered = std::mem::take(&mut self.buffered);
        self.first = None;
        self.last = None;
        self.wal_synced = false;
        self.durability_medium = None;
        self.kind = None;
        Ok((buffered, medium))
    }
}

/// One stable ceiling per admitted session.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct VersionVector(pub BTreeMap<SessionId, RevisionId>);

impl VersionVector {
    pub fn scalar_meet(&self) -> RevisionId {
        self.0.values().min().copied().unwrap_or(RevisionId::ZERO)
    }

    pub fn fetch_ceiling(&self) -> RevisionId {
        self.0.values().max().copied().unwrap_or(RevisionId::ZERO)
    }

    pub fn get(&self, session: SessionId) -> Option<RevisionId> {
        self.0.get(&session).copied()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&SessionId, &RevisionId)> {
        self.0.iter()
    }
}

/// Per-session outstanding and stable tracking.
pub struct SessionWatermarks {
    sessions: RwLock<BTreeMap<u32, Arc<RevisionWatermark>>>,
    counters: Mutex<PersistedCounters>,
    counters_root: PathBuf,
}

impl SessionWatermarks {
    pub fn open(root: &Path) -> std::io::Result<Arc<Self>> {
        let mut counters = persisted_counters::load_counters(root)?;
        if counters.next_session == 0 {
            counters.next_session = 1;
        }
        let mut map = BTreeMap::new();
        map.insert(
            GLOBAL_SESSION,
            Arc::new(RevisionWatermark::new(counters.revision)),
        );
        Ok(Arc::new(Self {
            sessions: RwLock::new(map),
            counters: Mutex::new(counters),
            counters_root: root.to_path_buf(),
        }))
    }

    pub fn counters(&self) -> PersistedCounters {
        *unwrap_lock(&self.counters)
    }

    fn ensure(&self, session: SessionId) -> Arc<RevisionWatermark> {
        if let Some(wm) = unwrap_read(&self.sessions).get(&session.0).cloned() {
            return wm;
        }
        unwrap_write(&self.sessions)
            .entry(session.0)
            .or_insert_with(|| Arc::new(RevisionWatermark::new(0)))
            .clone()
    }

    pub fn watermark_for(&self, session: SessionId) -> Arc<RevisionWatermark> {
        self.ensure(session)
    }

    pub fn session_zero(&self) -> Arc<RevisionWatermark> {
        self.watermark_for(SessionId(GLOBAL_SESSION))
    }

    pub fn allocate(&self) -> RevisionId {
        self.session_zero().allocate()
    }

    pub fn retire(&self, rev: RevisionId) {
        self.watermark_for(SessionId(rev.session())).retire(rev);
    }

    pub fn retire_failed(&self, rev: RevisionId, error: impl Into<String>) {
        self.watermark_for(SessionId(rev.session()))
            .retire_failed(rev, error);
    }

    pub fn failed_revisions(&self) -> Vec<FailedRevision> {
        let mut out = Vec::new();
        for wm in unwrap_read(&self.sessions).values() {
            out.extend(wm.failed_revisions());
        }
        out.sort_by_key(|failed| failed.revision);
        out
    }

    pub fn head_revision(&self) -> RevisionId {
        unwrap_read(&self.sessions)
            .values()
            .map(|wm| wm.allocated())
            .max()
            .unwrap_or(RevisionId::ZERO)
    }

    pub fn stable_revision(&self) -> RevisionId {
        unwrap_read(&self.sessions)
            .values()
            .map(|wm| wm.stable_revision())
            .min()
            .unwrap_or(RevisionId::ZERO)
    }

    pub fn stable_for(&self, session: SessionId) -> RevisionId {
        self.watermark_for(session).stable_revision()
    }

    pub fn capture_version_vector(&self) -> VersionVector {
        let map = unwrap_read(&self.sessions);
        VersionVector(
            map.iter()
                .map(|(&sid, wm)| (SessionId(sid), wm.stable_revision()))
                .collect(),
        )
    }

    /// Mint a session id and persist the next counter before returning.
    ///
    /// The counter mutex is held only here. Claim append does not take it.
    pub fn mint_session_id(&self) -> std::io::Result<SessionId> {
        let mut counters = unwrap_lock(&self.counters);
        let id = loop {
            let id = counters.next_session;
            counters.next_session = match id.wrapping_add(1) {
                0 => 1,
                next => next,
            };
            if id != GLOBAL_SESSION {
                break id;
            }
        };
        persisted_counters::save_counters(&self.counters_root, &counters)?;
        drop(counters);
        self.ensure(SessionId(id));
        Ok(SessionId(id))
    }

    pub fn note_legacy_revision(&self, rev: RevisionId) -> std::io::Result<()> {
        let mut counters = unwrap_lock(&self.counters);
        let seq = rev.legacy_sequence();
        if seq > counters.revision {
            counters.revision = seq;
            persisted_counters::save_counters(&self.counters_root, &counters)?;
        }
        Ok(())
    }

    /// Make sure recovered session ids stay above the mint cursor.
    pub fn raise_next_session(&self, next: u32) -> std::io::Result<()> {
        let mut counters = unwrap_lock(&self.counters);
        if next > counters.next_session {
            counters.next_session = next;
            persisted_counters::save_counters(&self.counters_root, &counters)?;
        }
        Ok(())
    }
}

/// Live state shared by clones of one [`WriteSession`].
struct SessionInner {
    id: SessionId,
    watermark: Arc<RevisionWatermark>,
    clock: Option<Mutex<HlcClock>>,
    writer: Arc<Mutex<Option<SessionWalWriter>>>,
    retirement: Arc<Mutex<SessionWalRetirement>>,
    pending: Mutex<PendingIntentState>,
    store: Arc<SessionWalStore>,
    handles: AtomicUsize,
    finished: AtomicBool,
}

impl SessionInner {
    fn has_pending(&self) -> bool {
        unwrap_lock(&self.pending).has_pending()
    }

    /// `Required` path: runs inside this session's own commit after its
    /// pending batch was consumed, so clearing pending is correct.
    fn truncate_committed_wal(&self) -> std::io::Result<()> {
        let mut writer = unwrap_lock(self.writer.as_ref());
        let Some(writer) = writer.as_mut() else {
            return Ok(());
        };
        writer.truncate_to(HEADER_LEN)
    }

    fn truncate_uncommitted_wal(&self) -> std::io::Result<()> {
        let mut writer = unwrap_lock(self.writer.as_ref());
        let Some(writer) = writer.as_mut() else {
            return Ok(());
        };
        writer.truncate_uncommitted()
    }

    fn drop_writer(&self) {
        unwrap_lock(self.writer.as_ref()).take();
    }

    /// Close the WAL handle and delete finished log files.
    ///
    /// Pending claims stay on disk so recovery can record
    /// `InterruptedSessionIntent`. A replication-required log stays until
    /// that gate is marked.
    fn finish_idle(&self) -> std::io::Result<()> {
        if self.finished.load(Ordering::SeqCst) {
            return Ok(());
        }
        if self.has_pending() {
            self.drop_writer();
            self.store.mark_idle(self.id);
            return Ok(());
        }
        let wal = self
            .store
            .root()
            .join("sessions")
            .join(format!("{}.wal", self.id.0));
        if wal.exists() && wal.metadata().map(|meta| meta.len()).unwrap_or(0) > HEADER_LEN {
            // A checkpointed intent that did not finish publishing stays for recovery.
            self.drop_writer();
            self.store.mark_idle(self.id);
            return Ok(());
        }
        self.drop_writer();
        self.store.mark_idle(self.id);
        let highest = unwrap_lock(&self.retirement).highest;
        if highest == RevisionId::ZERO {
            self.store.remove_log_files(self.id)?;
        } else {
            let _ = self.store.try_retire(self.id)?;
            if !self.store.wal_exists(self.id) {
                self.store.remove_retire_marker(self.id)?;
            }
        }
        self.finished.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// Contention-free write handle for one asserting stream.
///
/// Clones share one log. The last handle to drop retires a finished log.
/// [`WriteSession::close`] does the same and reports a pending intent.
pub struct WriteSession {
    inner: Arc<SessionInner>,
}

impl WriteSession {
    pub fn open(
        watermarks: &SessionWatermarks,
        store: Arc<SessionWalStore>,
    ) -> std::io::Result<Self> {
        let id = watermarks.mint_session_id()?;
        let writer = SessionWalWriter::open(store.root(), id)?;
        store.mark_live(id);
        let inner = Arc::new(SessionInner {
            id,
            watermark: watermarks.watermark_for(id),
            clock: Some(Mutex::new(HlcClock::new(id))),
            writer: Arc::new(Mutex::new(Some(writer))),
            retirement: store.retirement_handle(id),
            pending: Mutex::new(PendingIntentState::default()),
            store: Arc::clone(&store),
            handles: AtomicUsize::new(1),
            finished: AtomicBool::new(false),
        });
        store.register_writer(id, Arc::downgrade(&inner.writer));
        Ok(Self { inner })
    }

    /// Hydrate the clock so the next stamp is past `observed`.
    pub fn receive(&self, observed: crate::hlc::HlcStamp) {
        if let Some(clock) = &self.inner.clock {
            unwrap_lock(clock).receive(observed);
        }
    }

    pub fn id(&self) -> SessionId {
        self.inner.id
    }

    pub fn uses_session_wal(&self) -> bool {
        unwrap_lock(self.inner.writer.as_ref()).is_some() && self.inner.id.0 != GLOBAL_SESSION
    }

    pub fn has_pending_intent(&self) -> bool {
        self.inner.has_pending()
    }

    /// Retire this session's log when nothing is pending.
    ///
    /// Fails if another clone is still alive, or if claims were asserted and
    /// not committed. A failed close leaves the log for recovery.
    pub fn close(self) -> Result<(), EngineError> {
        if self.inner.handles.load(Ordering::SeqCst) != 1 {
            return Err(EngineError::Intent(
                "cannot close a write session while a clone is still alive".into(),
            ));
        }
        if self.inner.has_pending() {
            return Err(EngineError::Intent(
                "cannot close a write session with a pending intent".into(),
            ));
        }
        self.inner.finish_idle()?;
        Ok(())
    }

    /// Drop pending claims and keep this session open.
    ///
    /// Those revisions are marked failed, so seal watermarks do not stall.
    /// The WAL is truncated to its header. Nothing is published.
    /// Works on a poisoned writer and drops pending.
    pub fn discard(&self) -> Result<(), EngineError> {
        if self.inner.handles.load(Ordering::SeqCst) != 1 {
            return Err(EngineError::Intent(
                "cannot discard a write session while a clone is still alive".into(),
            ));
        }
        let pending = {
            let mut state = unwrap_lock(&self.inner.pending);
            let claims = std::mem::take(&mut state.buffered);
            state.first = None;
            state.last = None;
            state.kind = None;
            state.wal_synced = false;
            state.durability_medium = None;
            claims
        };
        for claim in &pending {
            self.retire_failed(claim.revision(), "discarded");
        }
        self.truncate_uncommitted_wal()?;
        Ok(())
    }

    pub fn stamp(&self) -> Result<RevisionId, ClockSkewError> {
        if self.inner.id.0 == GLOBAL_SESSION {
            return Ok(self.inner.watermark.allocate());
        }
        let stamp = {
            let mut clock =
                unwrap_lock(self.inner.clock.as_ref().expect("hlc session has a clock"));
            clock.stamp()?
        };
        let rev = RevisionId::from_stamp(stamp);
        self.inner.watermark.register_outstanding(rev);
        Ok(rev)
    }

    pub fn stamp_n(&self, count: u64) -> Result<RevisionRange, ClockSkewError> {
        debug_assert!(count > 0, "stamp_n requires count > 0");
        if self.inner.id.0 == GLOBAL_SESSION {
            return Ok(self.inner.watermark.allocate_n(count));
        }
        let stamps = {
            let mut clock =
                unwrap_lock(self.inner.clock.as_ref().expect("hlc session has a clock"));
            clock.stamp_n(count)?
        };
        let first = RevisionId::from_stamp(stamps[0]);
        let last = RevisionId::from_stamp(*stamps.last().unwrap());
        for stamp in stamps {
            self.inner
                .watermark
                .register_outstanding(RevisionId::from_stamp(stamp));
        }
        Ok(RevisionRange::new(first, last))
    }

    pub(crate) fn append_wal(&self, claim: &Claim) -> std::io::Result<()> {
        let mut writer = unwrap_lock(self.inner.writer.as_ref());
        let Some(writer) = writer.as_mut() else {
            return Ok(());
        };
        writer.append_claim(claim)?;
        Ok(())
    }

    pub(crate) fn append_intent(&self, checkpoint: &IntentCheckpoint) -> std::io::Result<()> {
        let mut writer = unwrap_lock(self.inner.writer.as_ref());
        let Some(writer) = writer.as_mut() else {
            return Ok(());
        };
        writer.append_intent(checkpoint)?;
        Ok(())
    }

    pub(crate) fn sync_wal(&self) -> std::io::Result<()> {
        let mut writer = unwrap_lock(self.inner.writer.as_ref());
        let Some(writer) = writer.as_mut() else {
            return Ok(());
        };
        writer.sync_group()
    }

    pub(crate) fn wal_mark(&self) -> crate::session_wal::PendingMark {
        let writer = unwrap_lock(self.inner.writer.as_ref());
        writer
            .as_ref()
            .map(crate::session_wal::SessionWalWriter::mark)
            .unwrap_or(crate::session_wal::PendingMark {
                pending_len: 0,
                pending_bytes: 0,
            })
    }

    pub(crate) fn wal_rollback_to(&self, mark: crate::session_wal::PendingMark) {
        let mut writer = unwrap_lock(self.inner.writer.as_ref());
        if let Some(writer) = writer.as_mut() {
            writer.rollback_to(mark);
        }
    }

    pub(crate) fn peek_checkpoint(&self) -> Result<IntentCheckpoint, String> {
        unwrap_lock(&self.inner.pending).build_checkpoint()
    }

    pub(crate) fn truncate_committed_wal(&self) -> std::io::Result<()> {
        self.inner.truncate_committed_wal()
    }

    pub(crate) fn truncate_uncommitted_wal(&self) -> std::io::Result<()> {
        self.inner.truncate_uncommitted_wal()
    }

    pub(crate) fn take_pending(&self) -> Result<(IntentCheckpoint, Vec<Claim>), String> {
        let mut pending = unwrap_lock(&self.inner.pending);
        let checkpoint = pending.build_checkpoint()?;
        if pending.buffered.is_empty() {
            return Err("no pending session intent to commit".into());
        }
        let buffered = std::mem::take(&mut pending.buffered);
        pending.first = None;
        pending.last = None;
        pending.kind = None;
        pending.wal_synced = false;
        pending.durability_medium = None;
        Ok((checkpoint, buffered))
    }

    pub(crate) fn note(&self, claim: Claim, kind: IntentOperationKind) {
        unwrap_lock(&self.inner.pending).note(claim, kind);
    }

    pub(crate) fn mark_durable(&self, medium: DurabilityMedium) -> DurableIntent {
        unwrap_lock(&self.inner.pending).mark_durable(medium);
        DurableIntent {
            session: self.inner.id,
            medium,
        }
    }

    pub(crate) fn take_durable_pending(
        &self,
        durable: &DurableIntent,
    ) -> Result<(IntentCheckpoint, Vec<Claim>, DurabilityMedium), String> {
        if durable.session != self.inner.id {
            return Err("durable intent token session mismatch".into());
        }
        let mut pending = unwrap_lock(&self.inner.pending);
        let checkpoint = pending.build_checkpoint()?;
        let (buffered, medium) = pending.take_if_durable()?;
        if durable.medium != medium {
            return Err("durable intent medium mismatch".into());
        }
        Ok((checkpoint, buffered, medium))
    }

    pub(crate) fn retire(&self, rev: RevisionId) {
        self.inner.watermark.retire(rev);
    }

    pub(crate) fn retire_failed(&self, rev: RevisionId, error: impl Into<String>) {
        self.inner.watermark.retire_failed(rev, error);
    }

    pub(crate) fn note_committed(&self, rev: RevisionId) -> std::io::Result<()> {
        let mut record = unwrap_lock(&self.inner.retirement);
        if rev > record.highest {
            record.highest = rev;
        }
        if self.inner.store.defer_persist() {
            Ok(())
        } else {
            self.inner.store.persist(self.inner.id, &record)
        }
    }
}

impl Clone for WriteSession {
    fn clone(&self) -> Self {
        self.inner.handles.fetch_add(1, Ordering::SeqCst);
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl Drop for WriteSession {
    fn drop(&mut self) {
        if self.inner.handles.fetch_sub(1, Ordering::SeqCst) == 1 {
            let _ = self.inner.finish_idle();
        }
    }
}
