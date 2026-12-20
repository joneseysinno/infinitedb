//! Block file: magic, identity, the sorted id filter, then the claims.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use crate::block::{BlockId, SealedBlock};
use crate::claim_codec::{decode_claim, encode_claim};
use crate::ids::{NodeId, RevisionId};
use std::collections::HashSet;

const MAGIC: &[u8; 8] = b"IDB_BLK6";
const SUM_MAGIC: &[u8; 8] = b"IDB_BSUM";
const TRAILER_LEN: usize = 8 + 32;

pub fn write_block(path: &Path, block: &SealedBlock) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        crate::fsio::create_dir_all(parent)?;
    }
    let mut bytes = Vec::new();
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&block.id.shard.to_le_bytes());
    bytes.extend_from_slice(&block.id.local.to_le_bytes());
    bytes.extend_from_slice(&(block.ids.len() as u32).to_le_bytes());
    for id in block.ids.iter() {
        bytes.extend_from_slice(&id.raw().to_le_bytes());
    }
    bytes.extend_from_slice(&(block.claims.len() as u32).to_le_bytes());
    for claim in block.claims.iter() {
        let encoded = encode_claim(claim);
        let len = u32::try_from(encoded.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "claim encoding exceeds u32")
        })?;
        bytes.extend_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(&encoded);
    }
    // Trailer (M6): a reader that predates it stops after the last claim
    // and never reads these bytes, so the block format stays 6.
    let sum = blake3::hash(&bytes);
    bytes.extend_from_slice(SUM_MAGIC);
    bytes.extend_from_slice(sum.as_bytes());
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(tmp, path)?;
    // The caller truncates the tail next. Without this, a power loss can keep
    // the truncate and lose the rename, and the claims are in neither place.
    crate::fsio::sync_parent(path)
}

/// Bounds-checked reads over a block's bytes. Every count and length is
/// checked against the bytes left before anything is allocated (M6).
struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        let end = self
            .at
            .checked_add(n)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| corrupt("block truncated"))?;
        let out = &self.bytes[self.at..end];
        self.at = end;
        Ok(out)
    }

    fn left(&self) -> usize {
        self.bytes.len() - self.at
    }

    fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn u128(&mut self) -> io::Result<u128> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }

    /// A count of items at least `min_bytes` each that the bytes left can hold.
    fn count(&mut self, min_bytes: usize) -> io::Result<usize> {
        let count = self.u32()? as usize;
        if count.saturating_mul(min_bytes) > self.left() {
            return Err(corrupt("block count exceeds its bytes"));
        }
        Ok(count)
    }
}

fn corrupt(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

pub fn read_block(path: &Path) -> io::Result<SealedBlock> {
    decode_block(&fs::read(path)?)
}

fn decode_block(bytes: &[u8]) -> io::Result<SealedBlock> {
    let mut cursor = Cursor { bytes, at: 0 };
    if cursor.take(8)? != MAGIC {
        return Err(corrupt("block magic mismatch"));
    }
    let shard = cursor.u16()?;
    let local = cursor.u64()?;
    let id_count = cursor.count(16)?;
    let mut ids = Vec::with_capacity(id_count);
    for _ in 0..id_count {
        ids.push(NodeId::from_raw(cursor.u128()?));
    }
    let claim_count = cursor.count(4)?;
    let mut claims = Vec::with_capacity(claim_count);
    for _ in 0..claim_count {
        let len = cursor.u32()? as usize;
        let encoded = cursor.take(len)?;
        let claim = decode_claim(encoded).map_err(|err| corrupt(&err.to_string()))?;
        claims.push(claim);
    }
    let body_end = cursor.at;
    match cursor.left() {
        // A block written before the checksum trailer.
        0 => {}
        TRAILER_LEN => {
            if cursor.take(SUM_MAGIC.len())? != SUM_MAGIC {
                return Err(corrupt("block trailer magic mismatch"));
            }
            if cursor.take(32)? != blake3::hash(&bytes[..body_end]).as_bytes() {
                return Err(corrupt("block checksum mismatch"));
            }
        }
        _ => return Err(corrupt("block has trailing bytes")),
    }
    let block = SealedBlock::seal(shard, local, claims);
    if block.ids.as_ref() != ids.as_slice() {
        return Err(corrupt("block id filter does not match its claims"));
    }
    Ok(block)
}

pub fn block_path(root: &Path, id: BlockId) -> std::path::PathBuf {
    root.join("shards")
        .join(id.shard.to_string())
        .join("blocks")
        .join(format!("{:016x}.blk", id.local))
}

/// A shard's blocks as `load_shard_blocks` found them.
#[derive(Debug, Default)]
pub struct ShardBlocks {
    /// Readable blocks in id order, each claim once.
    pub blocks: Vec<SealedBlock>,
    /// Blocks that failed to read, by the id their file name gives, with
    /// the reason. Their files stay where they are.
    pub corrupt: Vec<(BlockId, String)>,
    /// The highest block number any file uses, readable or not. New blocks
    /// are numbered past it so a corrupt file is never overwritten.
    pub newest_local: Option<u64>,
}

fn local_from_name(name: &str) -> Option<u64> {
    u64::from_str_radix(name.strip_suffix(".blk")?, 16).ok()
}

/// Load a shard's blocks in id order, each claim once (D-050-30).
///
/// Compaction writes the merged block, then deletes the blocks it
/// replaced. A crash between the two leaves both on disk, so a claim can
/// sit in a newer block and an older one. Newer blocks win: an older
/// block's copy of a claim a newer block holds is dropped, and an older
/// block left with nothing is deleted, since every claim in it is durable
/// in a newer block.
///
/// A block that fails to read (bad magic, a count past its bytes, a bad
/// checksum) is quarantined: reported in [`ShardBlocks::corrupt`] and left
/// on disk, and the rest of the shard opens (M6).
pub fn load_shard_blocks(root: &Path, shard: u16) -> io::Result<ShardBlocks> {
    let dir = root.join("shards").join(shard.to_string()).join("blocks");
    let mut out = ShardBlocks::default();
    if !dir.exists() {
        return Ok(out);
    }
    let mut blocks = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let text = name.to_string_lossy();
        if !text.ends_with(".blk") {
            continue;
        }
        let named = local_from_name(&text);
        match read_block(&entry.path()) {
            Ok(block) => {
                out.newest_local = out.newest_local.max(Some(block.id.local)).max(named);
                blocks.push((entry.path(), block));
            }
            Err(err) => {
                out.newest_local = out.newest_local.max(named);
                let local = named.unwrap_or(u64::MAX);
                out.corrupt
                    .push((BlockId { shard, local }, format!("{text}: {err}")));
            }
        }
    }
    out.corrupt.sort_by_key(|(id, _)| *id);
    blocks.sort_by_key(|(_, block)| block.id.local);
    let mut seen: HashSet<(NodeId, RevisionId)> = HashSet::new();
    let mut kept = Vec::with_capacity(blocks.len());
    for (path, block) in blocks.into_iter().rev() {
        let fresh = block
            .claims
            .iter()
            .filter(|claim| !seen.contains(&claim.residence_key()))
            .count();
        if fresh == 0 && !block.claims.is_empty() {
            crate::fsio::remove_file(&path)?;
            continue;
        }
        let block = if fresh == block.claims.len() {
            block
        } else {
            let claims = block
                .claims
                .iter()
                .filter(|claim| !seen.contains(&claim.residence_key()))
                .cloned()
                .collect();
            SealedBlock::seal(block.id.shard, block.id.local, claims)
        };
        seen.extend(block.claims.iter().map(|claim| claim.residence_key()));
        kept.push(block);
    }
    kept.reverse();
    out.blocks = kept;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claim::Claim;
    use crate::ids::{RevisionId, SpaceId};
    use crate::kind::Kind;

    fn claim(id: u128, seq: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("member"),
        )
        .with_payload(vec![seq as u8])
    }

    #[test]
    fn a_block_roundtrips_and_stays_sorted() {
        let dir = tempfile::tempdir().unwrap();
        let block = SealedBlock::seal(2, 7, vec![claim(9, 2), claim(3, 1), claim(3, 4)]);
        assert!(block.claims[0].id() <= block.claims[1].id());
        let path = block_path(dir.path(), block.id);
        write_block(&path, &block).unwrap();
        let loaded = read_block(&path).unwrap();
        assert_eq!(loaded.id, block.id);
        assert_eq!(loaded.claims.as_ref(), block.claims.as_ref());
        assert_eq!(
            loaded.ids.as_ref(),
            &[NodeId::from_raw(3), NodeId::from_raw(9)]
        );
    }
}
