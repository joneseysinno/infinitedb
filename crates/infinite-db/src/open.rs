//! Recovery on open.
//!
//! Per session, committed frames replay in WAL order. A run closed by an
//! intent checkpoint is admitted. A durable tail with no checkpoint is an
//! interrupted intent: it is not admitted, and one error claim records
//! `InterruptedSessionIntent`. A corrupt file is quarantined and does not
//! block the rest of open. Checksums and the committed-length header are the
//! same gates as 0.4.1.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use crate::block_codec::load_shard_blocks;
use crate::claim::Claim;
use crate::engine_error::EngineError;
use crate::error_record::{
    ERROR_SCOPE, ErrorKind, ErrorRecordEntry, OperationErrorRecord, OperationRevisionRange,
};
use crate::error_record_codec::encode_error_record;
use crate::format::{self, FORMAT_VERSION_V6};
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::io_thread::IoThreadConfig;
use crate::kind::{KIND_ERROR, Kind};
use crate::replication_gate::ReplicationGatePolicy;
use crate::session::SessionWatermarks;
use crate::session_wal::{
    HEADER_LEN, SessionWalFrame, SessionWalReader, SessionWalWriter, list_session_wal_ids,
};
use crate::session_wal_store::SessionWalStore;
use crate::snapshot_store;
use crate::storage_error::StorageError;
use crate::timed_fast_path::TimedFastPathPolicy;
use crate::write_queue::{append_claims, load_shard, shard_index, shard_path};

#[derive(Debug, Clone)]
pub struct OpenOptions {
    pub shard_count: usize,
    pub replication: ReplicationGatePolicy,
    pub io: IoThreadConfig,
    pub fast_path: TimedFastPathPolicy,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            shard_count: 8,
            replication: ReplicationGatePolicy::NotApplicable,
            io: IoThreadConfig::default(),
            fast_path: TimedFastPathPolicy::default(),
        }
    }
}

pub(crate) struct Recovered {
    pub root: PathBuf,
    pub tails: Vec<Vec<Claim>>,
    pub watermarks: std::sync::Arc<SessionWatermarks>,
    pub store: std::sync::Arc<SessionWalStore>,
    pub options: OpenOptions,
    pub next_snapshot: u64,
}

pub(crate) fn recover(root: &Path, options: OpenOptions) -> Result<Recovered, EngineError> {
    if root.exists() {
        if let Some(found) = format::read_format(root)? {
            if found != FORMAT_VERSION_V6 {
                return Err(StorageError::UnsupportedFormat {
                    found,
                    supported: FORMAT_VERSION_V6,
                }
                .into());
            }
        }
    }
    fs::create_dir_all(root)?;
    format::ensure_v6(root)?;
    let shard_count = options.shard_count.max(1);
    let mut options = options;
    options.shard_count = shard_count;
    let mut tails = Vec::with_capacity(shard_count);
    let mut present: HashSet<(NodeId, RevisionId)> = HashSet::new();
    let mut sealed_sessions: Vec<(u32, RevisionId)> = Vec::new();
    for index in 0..shard_count {
        for block in load_shard_blocks(root, index as u16)? {
            for claim in block.claims.iter() {
                present.insert(claim.residence_key());
                sealed_sessions.push((claim.session().0, claim.revision()));
            }
        }
        let mut tail = load_shard(&shard_path(root, index))?;
        tail.retain(|claim| present.insert(claim.residence_key()));
        tails.push(tail);
    }
    let store = SessionWalStore::open(root.to_path_buf(), options.replication);
    let watermarks = SessionWatermarks::open(root)?;
    let wal_ids = list_session_wal_ids(root)?;
    let mut fresh = vec![Vec::new(); shard_count];

    for session in wal_ids {
        match SessionWalReader::open(root, session)
            .and_then(|reader| reader.read_committed_frames())
        {
            Err(err) => store.quarantine(session, err.to_string()),
            Ok(frames) => {
                let (groups, trailing) = split_frames(frames);
                for group in groups {
                    stage(&mut tails, &mut fresh, &mut present, group);
                }
                if !trailing.is_empty() {
                    stage(
                        &mut tails,
                        &mut fresh,
                        &mut present,
                        vec![interrupted_claim(session, &trailing)],
                    );
                }
                let mut writer = SessionWalWriter::open(root, session)?;
                writer.truncate_to(HEADER_LEN)?;
            }
        }
    }

    for (index, claims) in fresh.iter().enumerate() {
        append_claims(&shard_path(root, index), claims)?;
    }

    let mut highest: BTreeMap<u32, RevisionId> = BTreeMap::new();
    for claim in tails.iter().flatten() {
        note_session(&mut highest, claim.session().0, claim.revision());
    }
    for (sid, revision) in sealed_sessions {
        note_session(&mut highest, sid, revision);
    }
    for (&sid, &revision) in &highest {
        watermarks
            .watermark_for(SessionId(sid))
            .seed_allocated(revision);
    }
    let mut next = watermarks.counters().next_session.max(1);
    for &sid in highest.keys() {
        next = next.max(sid.saturating_add(1));
    }
    watermarks.raise_next_session(next)?;
    store.gc_finished_logs()?;

    Ok(Recovered {
        root: root.to_path_buf(),
        tails,
        watermarks,
        store,
        options,
        next_snapshot: snapshot_store::next_snapshot_id(root)?,
    })
}

fn note_session(highest: &mut BTreeMap<u32, RevisionId>, sid: u32, revision: RevisionId) {
    highest
        .entry(sid)
        .and_modify(|current| {
            if revision > *current {
                *current = revision;
            }
        })
        .or_insert(revision);
}

fn split_frames(frames: Vec<SessionWalFrame>) -> (Vec<Vec<Claim>>, Vec<Claim>) {
    let mut groups = Vec::new();
    let mut current = Vec::new();
    for frame in frames {
        match frame {
            SessionWalFrame::Claim(claim) => current.push(claim),
            SessionWalFrame::Intent(_) => groups.push(std::mem::take(&mut current)),
        }
    }
    (groups, current)
}

fn stage(
    tails: &mut [Vec<Claim>],
    fresh: &mut [Vec<Claim>],
    present: &mut HashSet<(NodeId, RevisionId)>,
    claims: Vec<Claim>,
) {
    for claim in claims {
        if !present.insert(claim.residence_key()) {
            continue;
        }
        let index = shard_index(claim.id(), tails.len());
        tails[index].push(claim.clone());
        fresh[index].push(claim);
    }
}

fn interrupted_claim(session: SessionId, trailing: &[Claim]) -> Claim {
    let first = trailing[0].revision();
    let last = trailing[trailing.len() - 1].revision();
    let record = OperationErrorRecord {
        kind: ErrorKind::InterruptedSessionIntent,
        revision_range: OperationRevisionRange::new(first, last),
        source_space: trailing[0].scope(),
        entries: trailing
            .iter()
            .enumerate()
            .map(|(index, _)| ErrorRecordEntry {
                index,
                item_id: 0,
                class: ErrorKind::InterruptedSessionIntent,
                message: format!("session {} durable without checkpoint", session.0),
            })
            .collect(),
    };
    Claim::new(NodeId::generate(), last, ERROR_SCOPE, Kind::new(KIND_ERROR))
        .with_payload(encode_error_record(&record))
}
