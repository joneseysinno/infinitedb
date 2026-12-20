//! One bounded queue and one I/O thread per id-hash shard.
//!
//! Routing is `hash(NodeId) mod N`. The thread owns the shard's tail file and
//! its sealed blocks. Writers only send on this shard's channel. Readers load
//! the published view and do not take the queue.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::claim::Claim;
use crate::claim_codec::{decode_claim, encode_claim};
use crate::group_commit::{IoCommand, MAX_GROUP_BYTES, MAX_GROUP_FRAMES, drain_write_group};
use crate::ids::NodeId;
use crate::lock_audit::{LockSite, note_lock, unwrap_lock};
use crate::shard::ShardState;
use crate::shard_view::{ShardViewHandle, claims_for};

const SHARD_MAGIC: &[u8; 8] = b"IDB_SHRD";

/// `NodeId` bytes mixed into a shard slot. Stable for a given `n`.
pub fn shard_index(id: NodeId, shard_count: usize) -> usize {
    debug_assert!(shard_count > 0);
    let mixed = id.raw().wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (mixed as usize) % shard_count
}

pub(crate) fn shard_path(root: &Path, index: usize) -> PathBuf {
    root.join("shards").join(format!("{index}.log"))
}

/// Decode shard records until the first incomplete, empty, or undecodable
/// record. A stop at or past `synced_len` (or with no checkpoint) is a torn
/// tail. A stop below `synced_len` is corruption.
pub(crate) fn load_shard_tolerant(
    path: &Path,
    index: u16,
    synced_len: Option<u64>,
) -> io::Result<(Vec<Claim>, u64)> {
    if !path.exists() {
        return Ok((Vec::new(), 0));
    }
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    if file_len == 0 {
        return finish_shard_load(index, synced_len, Vec::new(), 0);
    }
    let mut magic = [0u8; 8];
    if file.read_exact(&mut magic).is_err() || &magic != SHARD_MAGIC {
        if file_len < 8 {
            return finish_shard_load(index, synced_len, Vec::new(), 0);
        }
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "shard log magic mismatch",
        ));
    }
    let mut out = Vec::new();
    let mut offset = 8u64;
    loop {
        let record_start = offset;
        let mut len_buf = [0u8; 4];
        match file.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                return finish_shard_load(index, synced_len, out, record_start);
            }
            Err(err) => return Err(err),
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        if len == 0 {
            return finish_shard_load(index, synced_len, out, record_start);
        }
        let mut buf = vec![0u8; len];
        if file.read_exact(&mut buf).is_err() {
            return finish_shard_load(index, synced_len, out, record_start);
        }
        match decode_claim(&buf) {
            Ok(claim) => {
                out.push(claim);
                offset = record_start + 4 + len as u64;
            }
            Err(_) => {
                return finish_shard_load(index, synced_len, out, record_start);
            }
        }
    }
}

fn finish_shard_load(
    index: u16,
    synced_len: Option<u64>,
    claims: Vec<Claim>,
    stop: u64,
) -> io::Result<(Vec<Claim>, u64)> {
    if let Some(floor) = synced_len {
        if stop < floor {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("shard {index} corrupt below its checkpointed length"),
            ));
        }
    }
    Ok((claims, stop))
}

pub(crate) fn truncate_shard(path: &Path, len: u64) -> io::Result<()> {
    if !path.exists() {
        return Ok(());
    }
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_all()?;
    Ok(())
}

pub(crate) fn append_claims(path: &Path, claims: &[Claim]) -> io::Result<()> {
    if claims.is_empty() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    if file.metadata()?.len() == 0 {
        file.write_all(SHARD_MAGIC)?;
    }
    file.seek(SeekFrom::End(0))?;
    for claim in claims {
        write_claim(&mut file, claim)?;
    }
    file.sync_all()?;
    Ok(())
}

fn write_claim(file: &mut File, claim: &Claim) -> io::Result<()> {
    let bytes = encode_claim(claim);
    let len = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "claim encoding exceeds u32"))?;
    file.write_all(&len.to_le_bytes())?;
    file.write_all(&bytes)?;
    Ok(())
}

fn broken() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "shard I/O thread stopped")
}

pub struct ShardQueue {
    tx: SyncSender<IoCommand>,
    view: Arc<ShardViewHandle>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl ShardQueue {
    pub fn spawn(
        root: &Path,
        index: usize,
        preloaded: Vec<Claim>,
        capacity: usize,
        interval: Duration,
        seal_claims: usize,
        seal_bytes: usize,
    ) -> io::Result<Arc<Self>> {
        let path = shard_path(root, index);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        if file.metadata()?.len() == 0 {
            file.write_all(SHARD_MAGIC)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::End(0))?;
        let view = Arc::new(ShardViewHandle::new());
        let state = ShardState::open(
            root,
            index as u16,
            preloaded,
            Arc::clone(&view),
            seal_claims,
            seal_bytes,
        )?;
        let (tx, rx) = sync_channel(capacity.max(1));
        let join = std::thread::Builder::new()
            .name(format!("shard-{index}"))
            .spawn(move || worker(rx, state, file, interval))?;
        Ok(Arc::new(Self {
            tx,
            view,
            join: Mutex::new(Some(join)),
        }))
    }

    pub fn enqueue_batch(&self, claims: Vec<Claim>) -> io::Result<()> {
        if claims.is_empty() {
            return Ok(());
        }
        note_lock(LockSite::ShardQueue);
        self.tx
            .send(IoCommand::WriteBatch(claims))
            .map_err(|_| broken())
    }

    /// Keep `claims` unpublished. The tail file is not written yet.
    pub fn hold_batch(&self, token: u64, claims: Vec<Claim>) -> io::Result<()> {
        if claims.is_empty() {
            return Ok(());
        }
        self.call(|done| IoCommand::WriteHold {
            token,
            claims,
            done,
        })
    }

    pub fn flush_held(&self, token: u64) -> io::Result<()> {
        self.flush_held_sync(token, true)
    }

    pub fn flush_held_sync(&self, token: u64, sync: bool) -> io::Result<()> {
        self.call(|done| IoCommand::FlushHold { token, sync, done })
    }

    pub fn publish_held(&self, token: u64) -> io::Result<()> {
        self.call(|done| IoCommand::PublishHold { token, done })
    }

    /// Seal the tail if it is past the seal limits.
    pub fn maybe_seal(&self) -> io::Result<()> {
        self.call(|done| IoCommand::MaybeSeal { done })
    }

    pub fn abort_held(&self, token: u64) -> io::Result<()> {
        self.call(|done| IoCommand::AbortHold { token, done })
    }

    /// Fsync the tail. Returns its length and the next block number.
    pub fn sync(&self) -> io::Result<(u64, u64)> {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        self.tx
            .send(IoCommand::Sync { done: done_tx })
            .map_err(|_| broken())?;
        done_rx.recv().map_err(|_| broken())?
    }

    pub fn seal(&self) -> io::Result<()> {
        self.call(|done| IoCommand::Seal { done })
    }

    pub fn compact(&self, policy: crate::catalog::CompactionPolicy) -> io::Result<()> {
        self.call(|done| IoCommand::Compact { policy, done })
    }

    fn call(
        &self,
        command: impl FnOnce(std::sync::mpsc::Sender<io::Result<()>>) -> IoCommand,
    ) -> io::Result<()> {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        self.tx.send(command(done_tx)).map_err(|_| broken())?;
        done_rx.recv().map_err(|_| broken())?
    }

    /// Claims visible to a reader. This loads the published view and does not
    /// take the shard queue.
    pub fn snapshot(&self) -> Vec<Claim> {
        self.view.load().claims()
    }

    pub fn claims_for(&self, id: NodeId) -> Vec<Claim> {
        claims_for(&self.view.load(), id)
    }

    pub fn view(&self) -> std::sync::Arc<crate::shard_view::ShardView> {
        self.view.load()
    }

    pub fn occupancy(&self) -> usize {
        self.view.load().len()
    }
}

impl Drop for ShardQueue {
    fn drop(&mut self) {
        let _ = self.tx.send(IoCommand::Shutdown);
        if let Some(handle) = unwrap_lock(&self.join).take() {
            let _ = handle.join();
        }
    }
}

fn worker(rx: Receiver<IoCommand>, mut state: ShardState, mut file: File, interval: Duration) {
    loop {
        let cmd = match rx.recv() {
            Ok(cmd) => cmd,
            Err(_) => break,
        };
        if matches!(cmd, IoCommand::Shutdown) {
            break;
        }
        match cmd {
            IoCommand::WriteHold {
                token,
                claims,
                done,
            } => {
                state.hold(token, claims);
                let _ = done.send(Ok(()));
                continue;
            }
            IoCommand::FlushHold { token, sync, done } => {
                let _ = done.send(state.flush_held(token, &mut file, sync));
                continue;
            }
            IoCommand::PublishHold { token, done } => {
                // No seal here: a multi-shard publish holds the publish gate
                // around this call, and seal I/O would stall readers (C3).
                state.publish_held(token);
                let _ = done.send(Ok(()));
                continue;
            }
            IoCommand::MaybeSeal { done } => {
                let result = if state.should_seal() {
                    state.seal(&mut file)
                } else {
                    Ok(())
                };
                let _ = done.send(result);
                continue;
            }
            IoCommand::AbortHold { token, done } => {
                state.abort_held(token);
                let _ = done.send(Ok(()));
                continue;
            }
            other => {
                let (group, barrier) =
                    drain_write_group(&rx, other, interval, MAX_GROUP_FRAMES, MAX_GROUP_BYTES);
                let mut failed: Option<io::Error> = None;
                let mut accepted = Vec::with_capacity(group.claims.len());
                for claim in group.claims {
                    if let Err(err) = write_claim(&mut file, &claim) {
                        failed = Some(err);
                        break;
                    }
                    accepted.push(claim);
                }
                if !accepted.is_empty() {
                    state.push_all(accepted);
                }
                if failed.is_none() && state.should_seal() {
                    if let Err(err) = state.seal(&mut file) {
                        failed = Some(err);
                    }
                }
                let stop = match barrier {
                    Some(IoCommand::Sync { done }) => {
                        let result = match failed.take() {
                            Some(err) => Err(err),
                            None => file
                                .sync_all()
                                .and_then(|()| file.seek(SeekFrom::End(0)))
                                .map(|len| (len, state.next_block())),
                        };
                        let _ = done.send(result);
                        false
                    }
                    Some(IoCommand::Seal { done }) => {
                        let result = match failed.take() {
                            Some(err) => Err(err),
                            None => state.seal(&mut file),
                        };
                        let _ = done.send(result);
                        false
                    }
                    Some(IoCommand::Compact { policy, done }) => {
                        let result = match failed.take() {
                            Some(err) => Err(err),
                            None => state.compact(policy, &mut file),
                        };
                        let _ = done.send(result);
                        false
                    }
                    Some(IoCommand::Shutdown) => true,
                    None => failed.is_some(),
                    Some(
                        IoCommand::Write(_)
                        | IoCommand::WriteBatch(_)
                        | IoCommand::WriteHold { .. }
                        | IoCommand::FlushHold { .. }
                        | IoCommand::PublishHold { .. }
                        | IoCommand::MaybeSeal { .. }
                        | IoCommand::AbortHold { .. },
                    ) => true,
                };
                if stop {
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_index_stays_inside_the_ring() {
        let n = 8;
        for id in 0..64u128 {
            let index = shard_index(NodeId::from_raw(id), n);
            assert!(index < n);
            assert_eq!(index, shard_index(NodeId::from_raw(id), n));
        }
    }
}
