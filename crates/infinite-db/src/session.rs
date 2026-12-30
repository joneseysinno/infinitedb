//! Write sessions, per-session watermarks, and version vectors.
//!
//! Transplanted from 0.4.1 `engine/session.rs`. The Hilbert key and the
//! derivation-bus sidecar are gone. A session holds its own clock, WAL writer,
//! and watermark. Minting a session id takes the counter lock; appending a
//! claim does not.

use crate::sealed::{DbRoot, Root};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crate::claim::Claim;
use crate::engine_error::EngineError;
use crate::hlc::{GLOBAL_SESSION, SessionId};
use crate::hlc_clock::{ClockSkewError, HlcClock, StampFloor};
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
///
/// A session that has finished (closed, nothing outstanding, nothing
/// pending) is *folded*: it leaves the map, and every session id below
/// `folded_below` that the map does not name is admitted in full. A vector
/// then names only the sessions open when it was captured, so capturing,
/// storing and comparing vectors costs the open sessions, not every session
/// the database has ever had (D-050-45). `folded_ceiling` is the highest
/// revision among the folded sessions, so [`Self::fetch_ceiling`] still sees
/// them.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct VersionVector {
    sessions: BTreeMap<SessionId, RevisionId>,
    folded_below: u32,
    folded_ceiling: RevisionId,
}

/// Set in a vector's count word when the folded fields follow it.
const FOLDED_FLAG: u32 = 0x8000_0000;

impl VersionVector {
    pub fn new() -> Self {
        Self::default()
    }

    /// A vector of exactly these sessions, with nothing folded.
    pub fn from_sessions(sessions: BTreeMap<SessionId, RevisionId>) -> Self {
        Self {
            sessions,
            ..Self::default()
        }
    }

    /// Every session id below `below` that this vector does not name is
    /// admitted in full; `ceiling` is the highest revision among them.
    pub fn with_folded(mut self, below: u32, ceiling: RevisionId) -> Self {
        self.folded_below = below;
        self.folded_ceiling = ceiling;
        self
    }

    pub fn folded_below(&self) -> u32 {
        self.folded_below
    }

    pub fn folded_ceiling(&self) -> RevisionId {
        self.folded_ceiling
    }

    /// True when `session` is folded here: admitted in full.
    pub fn is_folded(&self, session: SessionId) -> bool {
        session.0 != GLOBAL_SESSION
            && session.0 < self.folded_below
            && !self.sessions.contains_key(&session)
    }

    /// The lowest ceiling of a named session, or the folded ceiling when no
    /// session is named.
    pub fn scalar_meet(&self) -> RevisionId {
        self.sessions
            .values()
            .min()
            .copied()
            .unwrap_or(self.folded_ceiling)
    }

    pub fn fetch_ceiling(&self) -> RevisionId {
        self.sessions
            .values()
            .max()
            .copied()
            .unwrap_or(RevisionId::ZERO)
            .max(self.folded_ceiling)
    }

    /// The ceiling for `session`: its entry, [`RevisionId::MAX`] when it is
    /// folded, or `None` when this vector admits none of it.
    pub fn get(&self, session: SessionId) -> Option<RevisionId> {
        match self.sessions.get(&session) {
            Some(revision) => Some(*revision),
            None if self.is_folded(session) => Some(RevisionId::MAX),
            None => None,
        }
    }

    /// True when this vector admits `revision` of `session`.
    pub fn admits(&self, session: SessionId, revision: RevisionId) -> bool {
        self.get(session).is_some_and(|ceiling| revision <= ceiling)
    }

    /// The named sessions. Folded sessions are not listed.
    pub fn iter(&self) -> impl Iterator<Item = (&SessionId, &RevisionId)> {
        self.sessions.iter()
    }

    pub fn sessions(&self) -> &BTreeMap<SessionId, RevisionId> {
        &self.sessions
    }

    /// Number of named sessions.
    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty() && self.folded_below == 0
    }

    /// Set `session`'s ceiling.
    pub fn insert(&mut self, session: SessionId, revision: RevisionId) {
        self.sessions.insert(session, revision);
    }

    /// Drop `session`'s entry. A folded session stays folded.
    pub fn remove(&mut self, session: SessionId) -> Option<RevisionId> {
        self.sessions.remove(&session)
    }

    /// Raise `session`'s ceiling to at least `revision`. A folded session
    /// is already admitted in full and stays folded.
    pub fn raise(&mut self, session: SessionId, revision: RevisionId) {
        if self.is_folded(session) {
            return;
        }
        let entry = self.sessions.entry(session).or_insert(revision);
        if revision > *entry {
            *entry = revision;
        }
    }

    /// This vector with its folded part spelled out against `present`: each
    /// folded session in `present` gets a named entry at its highest
    /// revision there, and nothing stays folded. A retention floor keeps
    /// this form, so a cut can be checked against each session it pruned.
    pub fn materialize(
        &self,
        present: impl IntoIterator<Item = (SessionId, RevisionId)>,
    ) -> VersionVector {
        let mut out = VersionVector::from_sessions(self.sessions.clone());
        for (session, revision) in present {
            if self.is_folded(session) {
                let entry = out.sessions.entry(session).or_insert(revision);
                if revision > *entry {
                    *entry = revision;
                }
            }
        }
        out
    }

    /// Append the vector's bytes. A vector with nothing folded writes the
    /// original layout (count, then session and packed stamp per entry), so
    /// those bytes are unchanged. A folded vector sets the count's high bit
    /// and writes `folded_below` and `folded_ceiling` after it.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        let count = u32::try_from(self.sessions.len()).expect("fewer than 2^31 open sessions");
        assert!(count & FOLDED_FLAG == 0, "fewer than 2^31 open sessions");
        if self.folded_below == 0 && self.folded_ceiling == RevisionId::ZERO {
            out.extend_from_slice(&count.to_le_bytes());
        } else {
            out.extend_from_slice(&(count | FOLDED_FLAG).to_le_bytes());
            out.extend_from_slice(&self.folded_below.to_le_bytes());
            out.extend_from_slice(&self.folded_ceiling.stamp().pack().to_le_bytes());
        }
        for (session, revision) in &self.sessions {
            out.extend_from_slice(&session.0.to_le_bytes());
            out.extend_from_slice(&revision.stamp().pack().to_le_bytes());
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(&mut out);
        out
    }

    /// Read a vector written by [`Self::encode_into`] at `*at`, and move
    /// `*at` past it. Every length is checked against the bytes left.
    pub fn decode_from(bytes: &[u8], at: &mut usize) -> Result<Self, String> {
        fn take<'a>(bytes: &'a [u8], at: &mut usize, n: usize) -> Result<&'a [u8], String> {
            let end = at
                .checked_add(n)
                .filter(|end| *end <= bytes.len())
                .ok_or_else(|| "truncated version vector".to_string())?;
            let slice = &bytes[*at..end];
            *at = end;
            Ok(slice)
        }
        let word = u32::from_le_bytes(take(bytes, at, 4)?.try_into().expect("4 bytes"));
        let mut vector = Self::default();
        if word & FOLDED_FLAG != 0 {
            vector.folded_below = u32::from_le_bytes(take(bytes, at, 4)?.try_into().expect("4"));
            let packed = u128::from_le_bytes(take(bytes, at, 16)?.try_into().expect("16"));
            vector.folded_ceiling = RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(packed));
        }
        let count = (word & !FOLDED_FLAG) as usize;
        if count > (bytes.len() - *at) / 20 {
            return Err("version vector count past its bytes".into());
        }
        for _ in 0..count {
            let session = u32::from_le_bytes(take(bytes, at, 4)?.try_into().expect("4"));
            let packed = u128::from_le_bytes(take(bytes, at, 16)?.try_into().expect("16"));
            vector.sessions.insert(
                SessionId(session),
                RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(packed)),
            );
        }
        Ok(vector)
    }
}

/// Per-session outstanding and stable tracking.
///
/// Only open sessions keep a watermark. A finished session is folded
/// (D-050-45): its watermark is dropped, and every captured vector admits it
/// in full through `folded_below`. So the per-commit work here, and the
/// memory, follow the open sessions rather than every session ever opened.
pub struct SessionWatermarks {
    registry: RwLock<Registry>,
    /// In-memory counters. `next_session` is the real mint cursor; the file
    /// may name a higher one (see [`SessionLease`]).
    counters: Mutex<PersistedCounters>,
    /// Changed only while `counters` is held.
    lease: Mutex<SessionLease>,
    counters_root: DbRoot,
    /// Commits made stable so far. A capture that sees it move starts over
    /// (D-050-64).
    retired_commits: AtomicU64,
    /// Every session's clock stamps above this (D-050-75).
    stamp_floor: StampFloor,
}

/// Session ids handed out without a `counters.bin` write (feedback F-1 and
/// F-11 together). `counters.bin` names `end` as the next session, so a
/// crash can never mint an id twice; it only skips the unused rest of the
/// lease, which never held a claim and is folded at reopen. Before, every
/// `open_session` rewrote `counters.bin` with two fsyncs and a rename, so a
/// session per command paid them on every command.
#[derive(Debug, Clone, Copy)]
struct SessionLease {
    /// Ids in `start..end` may be minted without persisting.
    start: u32,
    end: u32,
}

/// Session ids reserved per `counters.bin` write.
pub const SESSION_ID_LEASE: u32 = 64;

/// Open sessions and the folded boundary, under one lock so a captured
/// vector never sees a minted session as folded.
struct Registry {
    sessions: BTreeMap<u32, Arc<RevisionWatermark>>,
    /// Every non-global id below this was minted. One the map does not name
    /// has finished and is folded.
    folded_below: u32,
    /// Highest revision among folded sessions.
    folded_ceiling: RevisionId,
    /// Failures kept from folded sessions, newest last.
    folded_failures: std::collections::VecDeque<FailedRevision>,
    /// Closed sessions that still had a revision outstanding when they
    /// closed. They fold on a later sweep.
    closing: std::collections::BTreeSet<u32>,
}

/// Failures kept from sessions that have folded.
const MAX_FOLDED_FAILURES: usize = 64;

impl SessionWatermarks {
    pub fn stamp_floor(&self) -> &StampFloor {
        &self.stamp_floor
    }

    pub fn open(root: &(impl Root + ?Sized)) -> std::io::Result<Arc<Self>> {
        let mut counters = persisted_counters::load_counters(root)?;
        if counters.next_session == 0 {
            counters.next_session = 1;
        }
        let mut sessions = BTreeMap::new();
        sessions.insert(
            GLOBAL_SESSION,
            Arc::new(RevisionWatermark::new(counters.revision)),
        );
        Ok(Arc::new(Self {
            registry: RwLock::new(Registry {
                sessions,
                folded_below: counters.next_session,
                folded_ceiling: RevisionId::ZERO,
                folded_failures: std::collections::VecDeque::new(),
                closing: std::collections::BTreeSet::new(),
            }),
            lease: Mutex::new(SessionLease {
                start: counters.next_session,
                end: counters.next_session,
            }),
            counters: Mutex::new(counters),
            counters_root: DbRoot::of(root),
            retired_commits: AtomicU64::new(0),
            stamp_floor: StampFloor::default(),
        }))
    }

    /// Persist `counters` with the session cursor raised to the lease end.
    /// The caller holds the `counters` lock.
    fn save_locked(&self, counters: &PersistedCounters) -> std::io::Result<()> {
        let lease = *unwrap_lock(&self.lease);
        let mut on_disk = *counters;
        if lease.start <= counters.next_session && counters.next_session <= lease.end {
            on_disk.next_session = lease.end;
        }
        persisted_counters::save_counters(&self.counters_root, &on_disk)
    }

    pub fn counters(&self) -> PersistedCounters {
        *unwrap_lock(&self.counters)
    }

    /// The watermark of an open session, or of session 0. A session that
    /// is not open gets a detached watermark: retiring into it does nothing,
    /// and nothing reads it back.
    fn ensure(&self, session: SessionId) -> Arc<RevisionWatermark> {
        if let Some(wm) = unwrap_read(&self.registry)
            .sessions
            .get(&session.0)
            .cloned()
        {
            return wm;
        }
        let mut registry = unwrap_write(&self.registry);
        if session.0 != GLOBAL_SESSION && session.0 < registry.folded_below {
            return Arc::new(RevisionWatermark::new(0));
        }
        registry
            .sessions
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
        self.retired_commits.fetch_add(1, Ordering::SeqCst);
    }

    pub fn retire_failed(&self, rev: RevisionId, error: impl Into<String>) {
        self.watermark_for(SessionId(rev.session()))
            .retire_failed(rev, error);
    }

    pub fn failed_revisions(&self) -> Vec<FailedRevision> {
        let registry = unwrap_read(&self.registry);
        let mut out: Vec<FailedRevision> = registry.folded_failures.iter().cloned().collect();
        for wm in registry.sessions.values() {
            out.extend(wm.failed_revisions());
        }
        out.sort_by_key(|failed| failed.revision);
        out
    }

    pub fn head_revision(&self) -> RevisionId {
        let registry = unwrap_read(&self.registry);
        registry
            .sessions
            .values()
            .map(|wm| wm.allocated())
            .max()
            .unwrap_or(RevisionId::ZERO)
            .max(registry.folded_ceiling)
    }

    /// The lowest stable revision of an open session. Folded sessions are
    /// stable through all of their revisions.
    pub fn stable_revision(&self) -> RevisionId {
        unwrap_read(&self.registry)
            .sessions
            .values()
            .map(|wm| wm.stable_revision())
            .min()
            .unwrap_or(RevisionId::ZERO)
    }

    /// `session`'s stable revision; [`RevisionId::MAX`] once it has folded.
    pub fn stable_for(&self, session: SessionId) -> RevisionId {
        {
            let registry = unwrap_read(&self.registry);
            if let Some(wm) = registry.sessions.get(&session.0) {
                return wm.stable_revision();
            }
            if session.0 != GLOBAL_SESSION && session.0 < registry.folded_below {
                return RevisionId::MAX;
            }
        }
        self.watermark_for(session).stable_revision()
    }

    /// The open sessions' stable revisions plus the folded boundary. Costs
    /// the open sessions.
    ///
    /// The vector is one instant: each commit is in it whole or not at all,
    /// and with a commit come all those that returned before it began. The
    /// ceilings are read one session at a time, so a capture that a commit
    /// overlaps reads them again; each retry means a commit finished
    /// (D-050-64).
    pub fn capture_version_vector(&self) -> VersionVector {
        loop {
            let before = self.retired_commits.load(Ordering::SeqCst);
            let vector = self.read_ceilings();
            if self.retired_commits.load(Ordering::SeqCst) == before {
                return vector;
            }
        }
    }

    /// Make one commit of the session `watermark` tracks stable, whole. The
    /// count moves after the ceiling and before the commit returns, so a
    /// capture that misses this commit cannot also hold a later one.
    fn retire_commit(
        &self,
        watermark: &RevisionWatermark,
        revs: impl IntoIterator<Item = RevisionId>,
    ) {
        watermark.retire_all(revs);
        self.retired_commits.fetch_add(1, Ordering::SeqCst);
    }

    fn read_ceilings(&self) -> VersionVector {
        let registry = unwrap_read(&self.registry);
        VersionVector::from_sessions(
            registry
                .sessions
                .iter()
                .map(|(&sid, wm)| (SessionId(sid), wm.stable_revision()))
                .collect(),
        )
        .with_folded(registry.folded_below, registry.folded_ceiling)
    }

    /// Number of sessions with a live watermark, session 0 included.
    pub fn open_sessions(&self) -> usize {
        unwrap_read(&self.registry).sessions.len()
    }

    /// Fold `session` if it has nothing outstanding. Called when its last
    /// handle finishes with every revision published or failed. Returns
    /// whether it folded.
    pub fn fold(&self, session: SessionId) -> bool {
        if session.0 == GLOBAL_SESSION {
            return false;
        }
        let mut registry = unwrap_write(&self.registry);
        Self::fold_locked(&mut registry, session.0)
    }

    /// Fold sessions an import wrote, given the highest revision in each,
    /// in one step: a captured vector holds the whole import or none of it.
    pub(crate) fn fold_imported(&self, highest: &[(SessionId, RevisionId)]) {
        let mut registry = unwrap_write(&self.registry);
        for (session, revision) in highest {
            registry.sessions.remove(&session.0);
            registry.folded_ceiling = registry.folded_ceiling.max(*revision);
        }
        self.retired_commits.fetch_add(1, Ordering::SeqCst);
    }

    /// Fold `session` under the registry lock, or queue it in `closing`
    /// while a revision is still outstanding.
    fn fold_locked(registry: &mut Registry, session: u32) -> bool {
        let Some(wm) = registry.sessions.get(&session).cloned() else {
            registry.closing.remove(&session);
            return false;
        };
        if wm.has_outstanding() {
            registry.closing.insert(session);
            return false;
        }
        registry.closing.remove(&session);
        registry.sessions.remove(&session);
        let stable = wm.stable_revision();
        if stable > registry.folded_ceiling {
            registry.folded_ceiling = stable;
        }
        for failed in wm.take_failed() {
            if registry.folded_failures.len() >= MAX_FOLDED_FAILURES {
                registry.folded_failures.pop_front();
            }
            registry.folded_failures.push_back(failed);
        }
        true
    }

    /// Fold every closed session whose last revision has since been retired.
    /// Cheap when nothing is waiting: `closing` is usually empty.
    pub fn sweep_closing(&self) {
        if unwrap_read(&self.registry).closing.is_empty() {
            return;
        }
        let mut registry = unwrap_write(&self.registry);
        let waiting: Vec<u32> = registry.closing.iter().copied().collect();
        for session in waiting {
            Self::fold_locked(&mut registry, session);
        }
    }

    /// After recovery: every session found on disk is finished. Fold them
    /// all below the mint cursor, with `ceiling` the highest revision seen.
    pub fn fold_recovered(&self, ceiling: RevisionId) {
        let next = unwrap_lock(&self.counters).next_session;
        let mut registry = unwrap_write(&self.registry);
        registry
            .sessions
            .retain(|&sid, _| sid == GLOBAL_SESSION || sid >= next);
        registry.closing.clear();
        registry.folded_below = registry.folded_below.max(next);
        if ceiling > registry.folded_ceiling {
            registry.folded_ceiling = ceiling;
        }
    }

    /// Mint a session id and open its watermark. `counters.bin` is written
    /// once per [`SESSION_ID_LEASE`] ids, before the first id of the lease
    /// is returned.
    ///
    /// The counter mutex is held only here. Claim append does not take it.
    /// The watermark is inserted before the folded boundary moves past the
    /// id, so no captured vector treats the new session as folded.
    pub fn mint_session(&self) -> std::io::Result<(SessionId, Arc<RevisionWatermark>)> {
        let mut counters = unwrap_lock(&self.counters);
        // Session ids are never reused (CF2): the last id is u32::MAX - 1,
        // so the cursor always has a next value, and a cursor at u32::MAX
        // refuses instead of wrapping back onto folded ids.
        let id = counters.next_session.max(1);
        debug_assert_ne!(id, GLOBAL_SESSION);
        if id == u32::MAX {
            return Err(std::io::Error::other(
                crate::engine_error::IdSpaceExhausted("session id"),
            ));
        }
        counters.next_session = id + 1;
        {
            let mut lease = unwrap_lock(&self.lease);
            let next = counters.next_session;
            if !(lease.start < next && next <= lease.end) {
                // Near the top of the id space take no lease, so the file
                // never names an id the wrapping cursor skips back past.
                let end = next.checked_add(SESSION_ID_LEASE).unwrap_or(next);
                *lease = SessionLease { start: id, end };
                drop(lease);
                if let Err(err) = self.save_locked(&counters) {
                    // Nothing past `next` is reserved on disk.
                    *unwrap_lock(&self.lease) = SessionLease {
                        start: next,
                        end: next,
                    };
                    return Err(err);
                }
            }
        }
        let watermark = Arc::new(RevisionWatermark::new(0));
        let mut registry = unwrap_write(&self.registry);
        let waiting: Vec<u32> = registry.closing.iter().copied().collect();
        for session in waiting {
            Self::fold_locked(&mut registry, session);
        }
        registry.sessions.insert(id, Arc::clone(&watermark));
        if counters.next_session > registry.folded_below {
            registry.folded_below = counters.next_session;
        }
        drop(registry);
        drop(counters);
        Ok((SessionId(id), watermark))
    }

    /// [`Self::mint_session`] without the watermark.
    pub fn mint_session_id(&self) -> std::io::Result<SessionId> {
        Ok(self.mint_session()?.0)
    }

    pub fn note_legacy_revision(&self, rev: RevisionId) -> std::io::Result<()> {
        let mut counters = unwrap_lock(&self.counters);
        let seq = rev.legacy_sequence();
        if seq > counters.revision {
            counters.revision = seq;
            self.save_locked(&counters)?;
        }
        Ok(())
    }

    /// Make sure recovered session ids stay above the mint cursor.
    pub fn raise_next_session(&self, next: u32) -> std::io::Result<()> {
        let mut counters = unwrap_lock(&self.counters);
        if next > counters.next_session {
            counters.next_session = next;
            self.save_locked(&counters)?;
        }
        Ok(())
    }
}

/// Live state shared by clones of one [`WriteSession`].
struct SessionInner {
    id: SessionId,
    watermark: Arc<RevisionWatermark>,
    /// To fold this session once it finishes (D-050-45).
    watermarks: Arc<SessionWatermarks>,
    clock: Option<Mutex<HlcClock>>,
    writer: Arc<Mutex<Option<SessionWalWriter>>>,
    retirement: Arc<Mutex<SessionWalRetirement>>,
    pending: Mutex<PendingIntentState>,
    store: Arc<SessionWalStore>,
    handles: AtomicUsize,
    finished: AtomicBool,
    /// Durability window (D-050-52): closing flushes it first, so a closed
    /// log never holds a group no cut covers.
    window: std::sync::OnceLock<Arc<crate::durability::DurabilityWindow>>,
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
        if let Some(window) = self.window.get() {
            let unsynced = unwrap_lock(self.writer.as_ref())
                .as_ref()
                .is_some_and(SessionWalWriter::has_unsynced);
            if unsynced {
                window.flush()?;
            }
        }
        if self.has_pending() {
            self.drop_writer();
            self.store.mark_idle(self.id);
            self.store.note_closed(self.id);
            // Pending revisions stay outstanding, so this only queues the
            // fold; it happens if they are ever retired.
            self.watermarks.fold(self.id);
            return Ok(());
        }
        if crate::session_wal::has_frames(self.store.root(), self.id) {
            // A checkpointed intent that did not finish publishing stays for
            // recovery. The log file staying does not stop the fold: once no
            // revision is outstanding, nothing more of this session can be
            // admitted in this process, and reopen folds it again.
            self.drop_writer();
            self.store.mark_idle(self.id);
            self.store.note_closed(self.id);
            self.watermarks.fold(self.id);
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
        // Every revision is published or failed and the log is retired:
        // nothing more can be admitted for this session, so it folds.
        self.watermarks.fold(self.id);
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
        watermarks: &Arc<SessionWatermarks>,
        store: Arc<SessionWalStore>,
    ) -> std::io::Result<Self> {
        let (id, watermark) = watermarks.mint_session()?;
        let writer = SessionWalWriter::open(store.root(), id)?;
        store.mark_live(id);
        let inner = Arc::new(SessionInner {
            id,
            watermark,
            watermarks: Arc::clone(watermarks),
            clock: Some(Mutex::new(HlcClock::above(
                id,
                watermarks.stamp_floor().clone(),
            ))),
            writer: Arc::new(Mutex::new(Some(writer))),
            retirement: store.retirement_handle(id),
            pending: Mutex::new(PendingIntentState::default()),
            store: Arc::clone(&store),
            handles: AtomicUsize::new(1),
            finished: AtomicBool::new(false),
            window: std::sync::OnceLock::new(),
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
        self.stamp_by(HlcClock::stamp)
    }

    /// A stamp at the instant of this session's last one (D-050-100).
    pub(crate) fn stamp_again(&self) -> Result<RevisionId, ClockSkewError> {
        self.stamp_by(HlcClock::stamp_again)
    }

    fn stamp_by(
        &self,
        issue: impl FnOnce(&mut HlcClock) -> Result<crate::hlc::HlcStamp, ClockSkewError>,
    ) -> Result<RevisionId, ClockSkewError> {
        if self.inner.id.0 == GLOBAL_SESSION {
            return Ok(self.inner.watermark.allocate());
        }
        let stamp = {
            let mut clock =
                unwrap_lock(self.inner.clock.as_ref().expect("hlc session has a clock"));
            issue(&mut clock)?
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

    pub(crate) fn set_window(&self, window: Arc<crate::durability::DurabilityWindow>) {
        let _ = self.inner.window.set(window);
    }

    /// Write the log group without an fsync (D-050-52).
    pub(crate) fn write_wal_group(&self) -> std::io::Result<()> {
        let mut writer = unwrap_lock(self.inner.writer.as_ref());
        let Some(writer) = writer.as_mut() else {
            return Ok(());
        };
        writer.write_group()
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

    /// Make one commit's revisions stable, all at once.
    pub(crate) fn retire_commit(&self, revs: impl IntoIterator<Item = RevisionId>) {
        self.inner
            .watermarks
            .retire_commit(&self.inner.watermark, revs);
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

#[cfg(test)]
mod fold_tests {
    use super::*;

    #[test]
    fn the_session_id_space_ends_instead_of_wrapping() {
        let dir = tempfile::tempdir().unwrap();
        let watermarks = SessionWatermarks::open(dir.path()).unwrap();
        watermarks.raise_next_session(u32::MAX - 1).unwrap();
        let (last, _) = watermarks.mint_session().unwrap();
        assert_eq!(last, SessionId(u32::MAX - 1));
        let Err(err) = watermarks.mint_session() else {
            panic!("minted past the end of the session id space");
        };
        let engine = crate::EngineError::from(err);
        assert!(
            matches!(
                engine,
                crate::EngineError::IdSpaceExhausted { what: "session id" }
            ),
            "{engine:?}"
        );
        drop(watermarks);
        let reopened = SessionWatermarks::open(dir.path()).unwrap();
        assert!(
            reopened.mint_session().is_err(),
            "the end survives a reopen"
        );
    }

    #[test]
    fn a_capture_never_holds_a_commit_without_the_one_before_it() {
        const COMMITS: u64 = 200_000;
        let dir = tempfile::tempdir().unwrap();
        let watermarks = SessionWatermarks::open(dir.path()).unwrap();
        let (first, first_wm) = watermarks.mint_session().unwrap();
        let (second, second_wm) = watermarks.mint_session().unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                // `second` commits `at` only once `first` has.
                for at in 1..=COMMITS {
                    for watermark in [&first_wm, &second_wm] {
                        let rev = RevisionId::legacy(at);
                        watermark.register_outstanding(rev);
                        watermarks.retire_commit(watermark, [rev]);
                    }
                }
            });
            loop {
                let vector = watermarks.capture_version_vector();
                let (first, second) = (vector.get(first), vector.get(second));
                assert!(first >= second, "{second:?} without {first:?}");
                if second == Some(RevisionId::legacy(COMMITS)) {
                    break;
                }
            }
        });
    }

    #[test]
    fn a_session_closed_with_a_revision_outstanding_folds_once_it_retires() {
        let dir = tempfile::tempdir().unwrap();
        let watermarks = SessionWatermarks::open(dir.path()).unwrap();
        let (session, watermark) = watermarks.mint_session().unwrap();
        let rev = RevisionId::legacy(5);
        watermark.register_outstanding(rev);
        assert!(
            !watermarks.fold(session),
            "outstanding revisions block the fold"
        );
        assert!(!watermarks.capture_version_vector().is_folded(session));
        watermark.retire_failed(rev, "test");
        watermarks.sweep_closing();
        let vector = watermarks.capture_version_vector();
        assert!(vector.is_folded(session));
        assert_eq!(watermarks.stable_for(session), RevisionId::MAX);
        assert!(
            watermarks
                .failed_revisions()
                .iter()
                .any(|failed| failed.revision == rev),
            "a folded session's failures are kept"
        );
    }

    #[test]
    fn a_minted_session_is_named_in_every_vector_until_it_folds() {
        let dir = tempfile::tempdir().unwrap();
        let watermarks = SessionWatermarks::open(dir.path()).unwrap();
        let (a, _) = watermarks.mint_session().unwrap();
        let (b, _) = watermarks.mint_session().unwrap();
        let vector = watermarks.capture_version_vector();
        assert!(vector.get(a).is_some() && !vector.is_folded(a));
        assert!(vector.get(b).is_some() && !vector.is_folded(b));
        assert!(watermarks.fold(a));
        let vector = watermarks.capture_version_vector();
        assert!(vector.is_folded(a));
        assert!(!vector.is_folded(b));
        assert_eq!(vector.len(), 2, "global and b");
    }
}
