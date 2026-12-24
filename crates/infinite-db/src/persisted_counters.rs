//! Named on-disk counter block (`counters.bin`).
//!
//! The 0.4 file was bincode. Format V6 has no 0.4 databases to open (D-ID5),
//! so this is a fixed little-endian layout.

use crate::sealed::Root;
use std::io;

pub const COUNTERS_MAGIC: &[u8; 8] = b"IDB_CTR1";
const COUNTERS_LEN: usize = 8 + 8 * 4 + 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PersistedCounters {
    pub revision: u64,
    pub next_block: u64,
    pub next_snapshot: u64,
    pub next_branch: u64,
    pub next_session: u32,
}

impl PersistedCounters {
    pub fn fresh() -> Self {
        Self {
            revision: 0,
            next_block: 1,
            next_snapshot: 1,
            next_branch: 1,
            next_session: 1,
        }
    }
}

pub fn counters_path(root: &(impl Root + ?Sized)) -> std::path::PathBuf {
    root.path().join("counters.bin")
}

pub fn load_counters(root: &(impl Root + ?Sized)) -> io::Result<PersistedCounters> {
    let path = counters_path(root);
    if !path.exists() {
        return Ok(PersistedCounters::fresh());
    }
    let bytes = crate::format::read_state(root, &path)?;
    decode_counters(&bytes)
}

pub fn save_counters(root: &(impl Root + ?Sized), counters: &PersistedCounters) -> io::Result<()> {
    crate::format::write_state(root, &counters_path(root), &encode_counters(counters))
}

pub fn encode_counters(counters: &PersistedCounters) -> Vec<u8> {
    let mut out = Vec::with_capacity(COUNTERS_LEN);
    out.extend_from_slice(COUNTERS_MAGIC);
    out.extend_from_slice(&counters.revision.to_le_bytes());
    out.extend_from_slice(&counters.next_block.to_le_bytes());
    out.extend_from_slice(&counters.next_snapshot.to_le_bytes());
    out.extend_from_slice(&counters.next_branch.to_le_bytes());
    out.extend_from_slice(&counters.next_session.to_le_bytes());
    out
}

pub fn decode_counters(bytes: &[u8]) -> io::Result<PersistedCounters> {
    if bytes.len() != COUNTERS_LEN || &bytes[..8] != COUNTERS_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "counters.bin is not IDB_CTR1",
        ));
    }
    let revision = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    let next_block = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
    let next_snapshot = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
    let next_branch = u64::from_le_bytes(bytes[32..40].try_into().unwrap());
    let next_session = u32::from_le_bytes(bytes[40..44].try_into().unwrap());
    Ok(PersistedCounters {
        revision,
        next_block,
        next_snapshot,
        next_branch,
        next_session,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_roundtrip() {
        let counters = PersistedCounters {
            revision: 9,
            next_block: 3,
            next_snapshot: 4,
            next_branch: 5,
            next_session: 8,
        };
        assert_eq!(
            decode_counters(&encode_counters(&counters)).unwrap(),
            counters
        );
    }
}
