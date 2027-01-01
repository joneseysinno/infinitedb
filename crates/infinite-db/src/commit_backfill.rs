//! Commit records for claims written before there was a commit log
//! (D-050-67, SES feedback F-17).
//!
//! `meta/commits.bin` first shipped in 0.5.1. A ledger from 0.5.0 holds
//! claims whose commits were never recorded, so
//! [`Database::cut_for_revision`] cannot answer for them, and nothing on
//! disk says where one commit ended and the next began. The writer may
//! know. This module lists those claims, takes the boundaries once, and
//! keeps a mark that they were reconstructed and not observed.

use crate::sealed::{self, Root};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::time::Duration;

use crate::commit_log::CommitRecord;
use crate::engine_error::EngineError;
use crate::hlc::{GLOBAL_SESSION, HlcStamp, SessionId};
use crate::ids::{NodeId, RevisionId};
use crate::lock_audit::{unwrap_lock, unwrap_write};
use crate::scope_commit::SpanIndex;
use crate::session::VersionVector;
use crate::write::Database;

const MAGIC: &[u8; 8] = b"IDB_RCM1";

/// The revisions one commit covers, first and last included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CommitSpan {
    pub session: SessionId,
    pub first: RevisionId,
    pub last: RevisionId,
}

impl CommitSpan {
    fn from_span((session, first, last): crate::scope_commit::Span) -> Self {
        Self {
            session,
            first,
            last,
        }
    }

    pub fn covers(&self, session: SessionId, revision: RevisionId) -> bool {
        self.session == session && self.first <= revision && revision <= self.last
    }

    fn overlaps(&self, other: &CommitSpan) -> bool {
        self.session == other.session && self.first <= other.last && other.first <= self.last
    }
}

/// A stored claim no commit record covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct UnrecordedClaim {
    pub session: SessionId,
    pub revision: RevisionId,
    pub id: NodeId,
}

fn refused(message: impl Into<String>) -> EngineError {
    EngineError::Intent(message.into())
}

impl Database {
    /// Every stored claim without a commit record, by session and then
    /// revision. Empty for a ledger that started on 0.5.1 or later.
    /// Session 0 is left out: legacy inserts are not commits.
    pub fn unrecorded_claims(&self) -> Result<Vec<UnrecordedClaim>, EngineError> {
        let spans = self.commits.spans()?;
        let index = SpanIndex::new(&spans);
        let mut out: Vec<UnrecordedClaim> = self
            .revision_keys()
            .into_iter()
            .filter(|claim| {
                claim.session.0 != GLOBAL_SESSION
                    && index.find(claim.session, claim.revision).is_none()
            })
            .collect();
        out.sort_unstable();
        Ok(out)
    }

    /// The commits after the first `position`, in the order they were made
    /// (D-050-101). Start at 0, and add the length of each answer to go on.
    /// An import is one commit for each writer it brought new claims of.
    ///
    /// A position is good until the database closes: after a crash, commits
    /// that overlapped may come in another order. To remember a place for
    /// longer, keep the commits themselves. [`Self::record_past_commits`]
    /// moves positions too.
    pub fn commits_from(&self, position: usize) -> Result<Vec<CommitSpan>, EngineError> {
        let spans = self.commits.spans_from(position)?;
        Ok(spans.into_iter().map(CommitSpan::from_span).collect())
    }

    /// Where the unrecorded commits probably began and ended: a new one
    /// starts when an id comes a second time, or when more than `gap`
    /// passed since the claim before. A guess, for a writer with nothing
    /// better: two commits closer together than `gap` that share no id come
    /// out as one.
    pub fn guess_commit_spans(&self, gap: Duration) -> Result<Vec<CommitSpan>, EngineError> {
        let gap = u64::try_from(gap.as_millis()).unwrap_or(u64::MAX);
        let recorded = self.recorded_spans()?;
        let mut out: Vec<CommitSpan> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for claim in self.unrecorded_claims()? {
            let joins = out.last().is_some_and(|open| {
                let between = CommitSpan {
                    first: open.last,
                    last: claim.revision,
                    ..*open
                };
                open.session == claim.session
                    && !seen.contains(&claim.id)
                    && claim
                        .revision
                        .stamp()
                        .physical_ms
                        .saturating_sub(open.last.stamp().physical_ms)
                        <= gap
                    && !recorded.iter().any(|span| span.overlaps(&between))
            });
            match out.last_mut() {
                Some(open) if joins => open.last = claim.revision,
                _ => {
                    seen.clear();
                    out.push(CommitSpan {
                        session: claim.session,
                        first: claim.revision,
                        last: claim.revision,
                    });
                }
            }
            seen.insert(claim.id);
        }
        Ok(out)
    }

    /// Record commits that were never recorded, so
    /// [`Self::cut_for_revision`] answers for them. Commits already
    /// recorded are kept, and the cuts of later ones gain what came before
    /// them. The new records are remembered as reconstructed: see
    /// [`Self::reconstructed_commits`].
    ///
    /// Each span must start and end at an unrecorded claim and overlap no
    /// other commit, and the spans of a session must cover every
    /// unrecorded claim it has. Otherwise nothing is written.
    ///
    /// Back the ledger up first: history reads will trust these boundaries.
    pub fn record_past_commits(&self, mut spans: Vec<CommitSpan>) -> Result<(), EngineError> {
        if spans.is_empty() {
            return Ok(());
        }
        {
            let _gate = unwrap_write(&self.commit_gate);
            let _order = unwrap_lock(&self.commit_order);
            spans.sort_unstable_by_key(|span| (span.last, span.session));
            self.check_past_commits(&spans)?;
            let records = with_past_commits(self.commits.records(), &spans);
            // Marked first: a mark without its record says nothing, a record
            // without its mark would pass for an observed one.
            let mut marked = read_marks(&self.root)?;
            marked.extend(&spans);
            marked.sort_unstable();
            marked.dedup();
            write_marks(&self.root, &marked)?;
            self.commits.rewrite(records)?;
        }
        self.checkpoint()
    }

    /// The commits [`Self::record_past_commits`] wrote. Their boundaries
    /// are the caller's word, not what the engine saw.
    pub fn reconstructed_commits(&self) -> Result<Vec<CommitSpan>, EngineError> {
        Ok(read_marks(&self.root)?)
    }

    fn recorded_spans(&self) -> Result<Vec<CommitSpan>, EngineError> {
        self.commits_from(0)
    }

    fn check_past_commits(&self, spans: &[CommitSpan]) -> Result<(), EngineError> {
        let mut by_session: BTreeMap<SessionId, Vec<RevisionId>> = BTreeMap::new();
        for claim in self.unrecorded_claims()? {
            by_session
                .entry(claim.session)
                .or_default()
                .push(claim.revision);
        }
        let mut taken = self.recorded_spans()?;
        taken.retain(|span| by_session.contains_key(&span.session));
        for span in spans {
            let claims = by_session.get(&span.session).map_or(&[][..], Vec::as_slice);
            if span.first > span.last
                || claims.binary_search(&span.first).is_err()
                || claims.binary_search(&span.last).is_err()
            {
                return Err(refused(format!(
                    "a commit of session {} must start and end at a claim without a commit record",
                    span.session.0
                )));
            }
            if taken.iter().any(|other| other.overlaps(span)) {
                return Err(refused(format!(
                    "two commits of session {} overlap at revision {}",
                    span.session.0, span.first
                )));
            }
            taken.push(*span);
        }
        for (session, claims) in &by_session {
            let own: Vec<&CommitSpan> = spans
                .iter()
                .filter(|span| span.session == *session)
                .collect();
            if own.is_empty() {
                continue;
            }
            if let Some(revision) = claims
                .iter()
                .find(|revision| !own.iter().any(|span| span.covers(*session, **revision)))
            {
                return Err(refused(format!(
                    "no commit given for session {} revision {revision}",
                    session.0
                )));
            }
        }
        Ok(())
    }
}

/// `records` with `spans` (by last revision) put where they belong: each
/// before the first record that ends after it. A record's vector gains the
/// past commits before it. Where the past session is folded in it already,
/// it admits all of it and stays as it is.
fn with_past_commits(records: Vec<CommitRecord>, spans: &[CommitSpan]) -> Vec<CommitRecord> {
    let mut out: Vec<CommitRecord> = Vec::with_capacity(records.len() + spans.len());
    let mut past = VersionVector::default();
    let mut waiting = spans.iter().peekable();
    let mut place =
        |out: &mut Vec<CommitRecord>, past: &mut VersionVector, before: Option<RevisionId>| {
            while let Some(span) =
                waiting.next_if(|span| before.is_none_or(|before| span.last < before))
            {
                let mut vector = out
                    .last()
                    .map(|record| record.vector.clone())
                    .unwrap_or_default();
                vector.raise(span.session, span.last);
                past.raise(span.session, span.last);
                out.push(CommitRecord {
                    session: span.session,
                    first: span.first,
                    last: span.last,
                    vector,
                });
            }
        };
    for mut record in records {
        place(&mut out, &mut past, Some(record.last));
        for (session, revision) in past.iter() {
            record.vector.raise(*session, *revision);
        }
        out.push(record);
    }
    place(&mut out, &mut past, None);
    out
}

fn marks_path(root: &(impl Root + ?Sized)) -> PathBuf {
    root.path().join("meta").join("reconstructed_commits.bin")
}

fn write_marks(root: &(impl Root + ?Sized), marks: &[CommitSpan]) -> io::Result<()> {
    let mut bytes = Vec::from(MAGIC.as_slice());
    for mark in marks {
        bytes.extend_from_slice(&mark.session.0.to_le_bytes());
        bytes.extend_from_slice(&mark.first.stamp().pack().to_le_bytes());
        bytes.extend_from_slice(&mark.last.stamp().pack().to_le_bytes());
    }
    let hash = blake3::hash(&bytes);
    bytes.extend_from_slice(hash.as_bytes());
    sealed::write_whole(root, &marks_path(root), &bytes)
}

fn read_marks(root: &(impl Root + ?Sized)) -> io::Result<Vec<CommitSpan>> {
    let bytes = match sealed::read_whole(root, &marks_path(root)) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err),
    };
    let corrupt = || io::Error::new(io::ErrorKind::InvalidData, "reconstructed_commits.bin");
    let at = bytes.len().checked_sub(32).ok_or_else(corrupt)?;
    let (body, hash) = bytes.split_at(at);
    let rows = body.strip_prefix(MAGIC.as_slice()).ok_or_else(corrupt)?;
    if blake3::hash(body).as_bytes() != hash || rows.len() % 36 != 0 {
        return Err(corrupt());
    }
    let revision = |bytes: &[u8]| {
        RevisionId::from_stamp(HlcStamp::unpack(u128::from_le_bytes(
            bytes.try_into().expect("16 bytes"),
        )))
    };
    Ok(rows
        .chunks_exact(36)
        .map(|row| CommitSpan {
            session: SessionId(u32::from_le_bytes(row[..4].try_into().expect("4 bytes"))),
            first: revision(&row[4..20]),
            last: revision(&row[20..36]),
        })
        .collect())
}
