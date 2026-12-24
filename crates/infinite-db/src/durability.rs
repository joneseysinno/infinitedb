//! Durability window: commits visible at once, durable within a bound
//! (D-050-52).
//!
//! With `OpenOptions::durability_window` set (embedded mode only), a
//! commit writes its session-log group without an fsync and publishes. A
//! flusher thread fsyncs every written log within the window, so commits
//! that arrive close together share one flush per session, whatever their
//! size or lane count.
//!
//! Per-session logs are separate files, and the kernel may write any of
//! them back early. So "on disk" alone would let a later commit survive a
//! crash while an earlier one it read did not. Each flush therefore ends by
//! writing a *durability cut* (`meta/durability_cut.bin`): the length of
//! every live session log, all taken at one instant, plus the highest
//! session id minted by then. Recovery cuts each log back to its length
//! (and logs of sessions minted later back to empty) before it replays
//! anything, so what survives a crash is always a prefix of commits in
//! real-time order. Sealed blocks wait for a flush first, and shard tails
//! past the last checkpoint are rebuilt from the cut logs.

use crate::sealed::{self, DbRoot, Root};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::hlc::SessionId;
use crate::lock_audit::unwrap_lock;
use crate::session::SessionWatermarks;
use crate::session_wal_store::SessionWalStore;

const MAGIC: &[u8; 8] = b"IDB_CUT1";

/// The lengths recovery cuts session logs back to.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DurabilityCut {
    /// Sessions minted after this have nothing durable.
    pub max_session: u32,
    /// Durable length of each session log that was live at the cut.
    pub lens: BTreeMap<u32, u64>,
}

impl DurabilityCut {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(24 + self.lens.len() * 12);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&self.max_session.to_le_bytes());
        out.extend_from_slice(&(self.lens.len() as u32).to_le_bytes());
        for (session, len) in &self.lens {
            out.extend_from_slice(&session.to_le_bytes());
            out.extend_from_slice(&len.to_le_bytes());
        }
        let hash = blake3::hash(&out);
        out.extend_from_slice(&hash.as_bytes()[..8]);
        out
    }

    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        let bad = |why: &str| io::Error::new(io::ErrorKind::InvalidData, why.to_string());
        if bytes.len() < 24 || &bytes[..8] != MAGIC {
            return Err(bad("durability cut header"));
        }
        let (body, sum) = bytes.split_at(bytes.len() - 8);
        if &blake3::hash(body).as_bytes()[..8] != sum {
            return Err(bad("durability cut checksum"));
        }
        let max_session = u32::from_le_bytes(body[8..12].try_into().unwrap());
        let count = u32::from_le_bytes(body[12..16].try_into().unwrap()) as usize;
        if body.len() != 16 + count * 12 {
            return Err(bad("durability cut length"));
        }
        let mut lens = BTreeMap::new();
        for entry in body[16..].chunks_exact(12) {
            let session = u32::from_le_bytes(entry[..4].try_into().unwrap());
            let len = u64::from_le_bytes(entry[4..].try_into().unwrap());
            lens.insert(session, len);
        }
        Ok(Self { max_session, lens })
    }
}

pub fn cut_path(root: &(impl Root + ?Sized)) -> PathBuf {
    root.path().join("meta").join("durability_cut.bin")
}

/// The cut the last open left, if it ran with a window.
pub fn read_cut(root: &(impl Root + ?Sized)) -> io::Result<Option<DurabilityCut>> {
    match sealed::read_whole(root, &cut_path(root)) {
        Ok(bytes) => DurabilityCut::decode(&bytes).map(Some),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

pub fn remove_cut(root: &(impl Root + ?Sized)) -> io::Result<()> {
    crate::fsio::remove_file(&cut_path(root)).map(|_| ())
}

#[derive(Default)]
struct Timer {
    /// When the oldest unflushed group was written.
    oldest: Option<Instant>,
    stop: bool,
}

pub struct DurabilityWindow {
    root: DbRoot,
    window: Duration,
    store: Arc<SessionWalStore>,
    watermarks: Arc<SessionWatermarks>,
    /// Commits write their group under a read hold; a cut takes every
    /// log's length under the write hold, so the lengths form one instant.
    /// Session minting and writer registration also take a read hold.
    writes: RwLock<()>,
    /// One flush at a time, so a barrier waits for one already running.
    flushing: Mutex<()>,
    timer: Mutex<Timer>,
    wake: Condvar,
    last_error: Mutex<Option<String>>,
    stopped: AtomicBool,
    flusher: Mutex<Option<JoinHandle<()>>>,
}

impl DurabilityWindow {
    pub fn start(
        root: &(impl Root + ?Sized),
        window: Duration,
        store: Arc<SessionWalStore>,
        watermarks: Arc<SessionWatermarks>,
    ) -> io::Result<Arc<Self>> {
        let this = Arc::new(Self {
            root: DbRoot::of(root),
            window,
            store,
            watermarks,
            writes: RwLock::new(()),
            flushing: Mutex::new(()),
            timer: Mutex::new(Timer::default()),
            wake: Condvar::new(),
            last_error: Mutex::new(None),
            stopped: AtomicBool::new(false),
            flusher: Mutex::new(None),
        });
        // Recovery left every log at its durable length: cut there now, so
        // a crash before the first flush keeps exactly what recovery kept.
        this.flush()?;
        let weak = Arc::downgrade(&this);
        let handle = std::thread::Builder::new()
            .name("durability-window".into())
            .spawn(move || flusher(weak))?;
        *unwrap_lock(&this.flusher) = Some(handle);
        Ok(this)
    }

    pub fn window(&self) -> Duration {
        self.window
    }

    /// Hold while writing a group or minting a session.
    pub fn write_hold(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        self.writes
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A group was written; flush it within the window.
    pub fn note_written(&self) {
        let mut timer = unwrap_lock(&self.timer);
        if timer.oldest.is_none() {
            timer.oldest = Some(Instant::now());
            self.wake.notify_one();
        }
    }

    /// Make every group written so far durable and write a new cut.
    pub fn flush(&self) -> io::Result<()> {
        let _one = unwrap_lock(&self.flushing);
        let mut cut = DurabilityCut::default();
        let writers = {
            let _instant = self
                .writes
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let writers = self.store.live_writers();
            cut.max_session = self.watermarks.counters().next_session.saturating_sub(1);
            for (session, writer) in &writers {
                if let Some(writer) = unwrap_lock(writer).as_ref() {
                    cut.lens.insert(*session, writer.committed_bytes());
                }
            }
            writers
        };
        let mut first_error = None;
        for (_, writer) in &writers {
            if let Some(writer) = unwrap_lock(writer).as_mut() {
                if let Err(err) = writer.sync_written() {
                    first_error.get_or_insert(err);
                }
            }
        }
        if let Some(err) = first_error {
            // A log that failed its fsync may have lost written groups;
            // the previous cut still stands for it, and the writer is
            // poisoned so nothing later claims to follow them.
            *unwrap_lock(&self.last_error) = Some(err.to_string());
            return Err(err);
        }
        sealed::write_whole(&self.root, &cut_path(&self.root), &cut.encode())
    }

    /// The last flush failure, if any (reported by `checkpoint_health`).
    pub fn last_error(&self) -> Option<String> {
        unwrap_lock(&self.last_error).clone()
    }

    pub fn stop(&self) -> io::Result<()> {
        if self.stopped.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        {
            let mut timer = unwrap_lock(&self.timer);
            timer.stop = true;
            self.wake.notify_all();
        }
        if let Some(handle) = unwrap_lock(&self.flusher).take() {
            let _ = handle.join();
        }
        self.flush()
    }
}

fn flusher(window: std::sync::Weak<DurabilityWindow>) {
    loop {
        let Some(this) = window.upgrade() else {
            return;
        };
        let due = {
            let mut timer = unwrap_lock(&this.timer);
            loop {
                if timer.stop {
                    return;
                }
                match timer.oldest {
                    None => {
                        // Wake now and then so a dropped database lets the
                        // thread end even without `stop`.
                        let (next, _) = this
                            .wake
                            .wait_timeout(timer, Duration::from_millis(200))
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        timer = next;
                        if timer.oldest.is_none() && !timer.stop {
                            break false;
                        }
                    }
                    Some(oldest) => {
                        let deadline = oldest + this.window;
                        let now = Instant::now();
                        if now >= deadline {
                            timer.oldest = None;
                            break true;
                        }
                        let (next, _) = this
                            .wake
                            .wait_timeout(timer, deadline - now)
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        timer = next;
                    }
                }
            }
        };
        if due {
            let _ = this.flush();
        }
        drop(this);
    }
}

/// Recovery's half (D-050-52): cut every session log to `cut` before replay.
pub fn apply_cut(
    root: &(impl Root + ?Sized),
    cut: &DurabilityCut,
    sessions: &[SessionId],
) -> io::Result<()> {
    for session in sessions {
        let len = match cut.lens.get(&session.0) {
            Some(len) => *len,
            None if session.0 > cut.max_session => 0,
            // Closed before the cut, after a flush that covered it.
            None => continue,
        };
        crate::session_wal::cut_session_wal(root, *session, len)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cut_round_trips_and_rejects_damage() {
        let mut cut = DurabilityCut {
            max_session: 9,
            ..DurabilityCut::default()
        };
        cut.lens.insert(3, 400);
        cut.lens.insert(7, 16);
        let bytes = cut.encode();
        assert_eq!(DurabilityCut::decode(&bytes).unwrap(), cut);
        let mut bad = bytes.clone();
        bad[13] ^= 1;
        assert!(DurabilityCut::decode(&bad).is_err());
        assert!(DurabilityCut::decode(&bytes[..10]).is_err());
    }
}
