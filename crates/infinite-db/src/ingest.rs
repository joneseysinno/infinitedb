//! Streaming ingest (D-050-55): load any number of claims within a fixed
//! memory budget, on parallel lanes, with batch sizes the engine picks.
//!
//! The caller hands over an iterator, so the whole input never has to sit in
//! memory. The calling thread pulls claims into batches, and any free lane
//! (a writer thread with its own session) takes the next batch, so a slow
//! commit on one lane never holds the others up.
//!
//! Revisions of one id keep the order the iterator gave them. The producer
//! keeps the ids of every batch handed out and not yet committed. A claim
//! whose id is among them waits until that batch has committed. Bulk loads
//! rarely repeat an id, so the wait almost never happens; when it does, it
//! costs one commit, not correctness.
//!
//! Three things bound the work in flight:
//! - Bytes: claims handed to a lane but not yet committed count against
//!   `in_flight_bytes`. The producer waits when it is reached. That is the
//!   backpressure that keeps memory flat however large the input is.
//! - Queue depth: at most `QUEUE_DEPTH` batches per lane wait to be taken.
//! - Batch size: each commit is timed, and the cost per claim, smoothed over
//!   recent commits, sets the next batch to as many claims as fit in
//!   `target_commit`, within `1..=max_batch_claims`. The batch size therefore
//!   follows the device and the load instead of being a constant (the
//!   self-sizing principle of the splittable-shards plan).
//!
//! Each batch is one intent, all or nothing. The ingest as a whole is not: if
//! a lane fails, the batches already committed stay committed, the rest are
//! not written, and the first error is returned.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::claim::Claim;
use crate::engine_error::EngineError;
use crate::write::Database;

/// Batches a lane may hold before the producer waits on it.
const QUEUE_DEPTH: usize = 2;
/// The first batch size, before any commit has been timed.
const FIRST_BATCH: usize = 256;
/// Claims in flight when neither the options nor `memory_budget` name it.
const DEFAULT_IN_FLIGHT: u64 = 256 << 20;

/// How [`Database::ingest`] runs. `Default` sizes everything itself.
#[derive(Debug, Clone)]
pub struct IngestOptions {
    /// Writer lanes, each with its own session. Zero (the default) means one
    /// per available CPU, at most the number of shards.
    pub lanes: usize,
    /// Bytes of claims handed to lanes and not yet committed. `None` (the
    /// default) uses a quarter of `OpenOptions::memory_budget`, or 256 MiB.
    pub in_flight_bytes: Option<u64>,
    /// The commit time batch sizes aim for. Shorter means smaller batches,
    /// lower latency per claim and less memory; longer means fewer commits.
    pub target_commit: Duration,
    /// The largest batch a lane commits at once.
    pub max_batch_claims: usize,
}

impl Default for IngestOptions {
    fn default() -> Self {
        Self {
            lanes: 0,
            in_flight_bytes: None,
            target_commit: Duration::from_millis(250),
            max_batch_claims: 16_384,
        }
    }
}

/// What an ingest did.
#[derive(Debug, Clone, Default)]
pub struct IngestReport {
    pub claims: u64,
    pub commits: u64,
    pub lanes: usize,
    /// The most claim bytes that were in flight at once.
    pub peak_in_flight_bytes: u64,
    /// The batch size the lanes had settled on at the end.
    pub final_batch_claims: usize,
    pub elapsed: Duration,
}

/// Bytes a claim holds while it waits in a batch: an estimate, used only to
/// bound memory, never written anywhere.
fn claim_bytes(claim: &Claim) -> u64 {
    let endpoints: usize = claim
        .endpoints()
        .iter()
        .map(|e| 64 + e.tags().len() * 24)
        .sum();
    (160 + claim.payload().len() + endpoints + claim.tags().len() * 24) as u64
}

#[derive(Default)]
struct Batch {
    claims: Vec<Claim>,
    ids: Vec<u128>,
    bytes: u64,
}

#[derive(Default)]
struct Flight {
    bytes: u64,
    peak: u64,
    /// Ids in batches handed out and not yet committed, with their count.
    ids: HashMap<u128, u32>,
}

/// What is in flight: the byte count that gives the producer backpressure,
/// and the ids that keep one id's revisions in order.
struct Budget {
    limit: u64,
    state: Mutex<Flight>,
    freed: Condvar,
}

impl Budget {
    /// Wait until `bytes` fit, or nothing is in flight (so one batch larger
    /// than the limit still moves), or the ingest has stopped.
    fn take(&self, batch: &Batch, stop: &AtomicBool) {
        let mut state = self.state.lock().unwrap();
        while state.bytes > 0
            && state.bytes + batch.bytes > self.limit
            && !stop.load(Ordering::SeqCst)
        {
            state = self.freed.wait(state).unwrap();
        }
        state.bytes += batch.bytes;
        state.peak = state.peak.max(state.bytes);
        for &id in &batch.ids {
            *state.ids.entry(id).or_insert(0) += 1;
        }
    }

    /// Wait until no batch in flight holds `id`, or the ingest has stopped.
    fn wait_for(&self, id: u128, stop: &AtomicBool) {
        let mut state = self.state.lock().unwrap();
        while state.ids.contains_key(&id) && !stop.load(Ordering::SeqCst) {
            state = self.freed.wait(state).unwrap();
        }
    }

    fn give(&self, bytes: u64, ids: &[u128]) {
        let mut state = self.state.lock().unwrap();
        state.bytes = state.bytes.saturating_sub(bytes);
        for id in ids {
            if let Some(n) = state.ids.get_mut(id) {
                *n -= 1;
                if *n == 0 {
                    state.ids.remove(id);
                }
            }
        }
        self.freed.notify_all();
    }

    fn holds(&self, id: u128) -> bool {
        self.state.lock().unwrap().ids.contains_key(&id)
    }
}

impl Database {
    /// Commit every claim of `claims` in batches on parallel lanes, holding
    /// at most about `in_flight_bytes` of them in memory (D-050-55). See the
    /// module documentation for ordering and failure.
    pub fn ingest<I>(&self, claims: I, options: IngestOptions) -> Result<IngestReport, EngineError>
    where
        I: IntoIterator<Item = Claim>,
    {
        let started = Instant::now();
        let shards = self.routing().len();
        let lanes = match options.lanes {
            0 => std::thread::available_parallelism()
                .map_or(1, |n| n.get())
                .min(shards),
            n => n,
        }
        .max(1);
        let max_batch = options.max_batch_claims.max(1);
        let budget = Budget {
            limit: options
                .in_flight_bytes
                .or(self.memory_budget.map(|b| b / 4))
                .unwrap_or(DEFAULT_IN_FLIGHT)
                .max(1),
            state: Mutex::new(Flight::default()),
            freed: Condvar::new(),
        };
        let batch_size = AtomicUsize::new(FIRST_BATCH.min(max_batch));
        let stop = AtomicBool::new(false);
        let failure: Mutex<Option<EngineError>> = Mutex::new(None);
        let commits = AtomicUsize::new(0);
        // Smoothed commit cost per claim, in ns; 0 until the first commit.
        let cost = std::sync::atomic::AtomicU64::new(0);
        let target = options.target_commit;

        let fail = |err: EngineError| {
            failure.lock().unwrap().get_or_insert(err);
            stop.store(true, Ordering::SeqCst);
            budget.freed.notify_all();
        };

        let (tx, rx) = sync_channel::<Batch>(lanes * QUEUE_DEPTH);
        // Only the lanes hold the receiver. When the last lane returns, the
        // receiver drops and a send blocked on a full queue fails instead
        // of waiting forever.
        let rx = Arc::new(Mutex::new(rx));
        let claims_seen = std::thread::scope(|scope| {
            for _ in 0..lanes {
                let rx = Arc::clone(&rx);
                let (budget, batch_size, stop, commits, fail, cost) =
                    (&budget, &batch_size, &stop, &commits, &fail, &cost);
                scope.spawn(move || {
                    let session = match self.open_session() {
                        Ok(session) => session,
                        Err(err) => return fail(err),
                    };
                    loop {
                        // Any free lane takes the next batch.
                        let Ok(batch) = rx.lock().unwrap().recv() else {
                            return;
                        };
                        if stop.load(Ordering::SeqCst) {
                            budget.give(batch.bytes, &batch.ids);
                            continue;
                        }
                        let n = batch.claims.len();
                        let t = Instant::now();
                        let mut result = Ok(());
                        for claim in batch.claims {
                            if let Err(err) = self.assert_claim(&session, claim) {
                                result = Err(err);
                                break;
                            }
                        }
                        let result = result.and_then(|()| self.commit(&session).map(|_| ()));
                        budget.give(batch.bytes, &batch.ids);
                        if let Err(err) = result {
                            return fail(err);
                        }
                        commits.fetch_add(1, Ordering::Relaxed);
                        // The cost per claim, smoothed over recent batches,
                        // sets the next size: as many claims as fit in the
                        // target. One slow commit (a checkpoint, a seal)
                        // moves it a quarter of the way, not all of it.
                        let per_claim = (t.elapsed().as_nanos() as u64 / n.max(1) as u64).max(1);
                        let smoothed = match cost.load(Ordering::Relaxed) {
                            0 => per_claim,
                            old => old - old / 4 + per_claim / 4,
                        };
                        cost.store(smoothed, Ordering::Relaxed);
                        let size = (target.as_nanos() as u64 / smoothed.max(1)) as usize;
                        batch_size.store(size.clamp(1, max_batch), Ordering::Relaxed);
                    }
                });
            }

            drop(rx);

            // A batch is also sent early once it holds a fair share of the
            // budget, so a small budget still bounds memory.
            let share = (budget.limit / (lanes * QUEUE_DEPTH) as u64).max(1);
            let send = |batch: Batch| {
                budget.take(&batch, &stop);
                if tx.send(batch).is_err() {
                    stop.store(true, Ordering::SeqCst);
                }
            };
            let mut buffer = Batch::default();
            let mut seen = 0u64;
            for claim in claims {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                let id = claim.id().raw();
                if budget.holds(id) {
                    // An earlier revision is still in flight: let it commit
                    // first, so this one lands after it.
                    budget.wait_for(id, &stop);
                }
                seen += 1;
                buffer.bytes += claim_bytes(&claim);
                buffer.ids.push(id);
                buffer.claims.push(claim);
                if buffer.claims.len() >= batch_size.load(Ordering::Relaxed)
                    || buffer.bytes >= share
                {
                    send(std::mem::take(&mut buffer));
                }
            }
            if !buffer.claims.is_empty() && !stop.load(Ordering::SeqCst) {
                send(buffer);
            }
            drop(tx);
            seen
        });

        if let Some(err) = failure.into_inner().unwrap() {
            return Err(err);
        }
        let peak = budget.state.lock().unwrap().peak;
        Ok(IngestReport {
            claims: claims_seen,
            commits: commits.load(Ordering::Relaxed) as u64,
            lanes,
            peak_in_flight_bytes: peak,
            final_batch_claims: batch_size.load(Ordering::Relaxed),
            elapsed: started.elapsed(),
        })
    }
}
