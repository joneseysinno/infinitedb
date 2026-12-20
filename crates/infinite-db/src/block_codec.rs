//! Block file: magic, identity, the sorted id filter, then the claims.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;

use crate::block::{BlockId, SealedBlock};
use crate::claim_codec::{decode_claim, encode_claim};
use crate::ids::{NodeId, RevisionId};
use std::collections::HashSet;

const MAGIC: &[u8; 8] = b"IDB_BLK6";

pub fn write_block(path: &Path, block: &SealedBlock) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        crate::fsio::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(MAGIC)?;
    file.write_all(&block.id.shard.to_le_bytes())?;
    file.write_all(&block.id.local.to_le_bytes())?;
    file.write_all(&(block.ids.len() as u32).to_le_bytes())?;
    for id in block.ids.iter() {
        file.write_all(&id.raw().to_le_bytes())?;
    }
    file.write_all(&(block.claims.len() as u32).to_le_bytes())?;
    for claim in block.claims.iter() {
        let bytes = encode_claim(claim);
        let len = u32::try_from(bytes.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "claim encoding exceeds u32")
        })?;
        file.write_all(&len.to_le_bytes())?;
        file.write_all(&bytes)?;
    }
    file.sync_all()?;
    drop(file);
    fs::rename(tmp, path)?;
    // The caller truncates the tail next. Without this, a power loss can keep
    // the truncate and lose the rename, and the claims are in neither place.
    crate::fsio::sync_parent(path)
}

pub fn read_block(path: &Path) -> io::Result<SealedBlock> {
    let mut file = File::open(path)?;
    let mut magic = [0u8; 8];
    file.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "block magic mismatch",
        ));
    }
    let shard = read_u16(&mut file)?;
    let local = read_u64(&mut file)?;
    let id_count = read_u32(&mut file)? as usize;
    let mut ids = Vec::with_capacity(id_count);
    for _ in 0..id_count {
        ids.push(NodeId::from_raw(read_u128(&mut file)?));
    }
    let claim_count = read_u32(&mut file)? as usize;
    let mut claims = Vec::with_capacity(claim_count);
    for _ in 0..claim_count {
        let len = read_u32(&mut file)? as usize;
        let mut buf = vec![0u8; len];
        file.read_exact(&mut buf)?;
        let claim = decode_claim(&buf)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
        claims.push(claim);
    }
    let block = SealedBlock::seal(shard, local, claims);
    if block.ids.as_ref() != ids.as_slice() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "block id filter does not match its claims",
        ));
    }
    Ok(block)
}

pub fn block_path(root: &Path, id: BlockId) -> std::path::PathBuf {
    root.join("shards")
        .join(id.shard.to_string())
        .join("blocks")
        .join(format!("{:016x}.blk", id.local))
}

/// Load a shard's blocks in id order, each claim once (D-050-30).
///
/// Compaction writes the merged block, then deletes the blocks it
/// replaced. A crash between the two leaves both on disk, so a claim can
/// sit in a newer block and an older one. Newer blocks win: an older
/// block's copy of a claim a newer block holds is dropped, and an older
/// block left with nothing is deleted, since every claim in it is durable
/// in a newer block.
pub fn load_shard_blocks(root: &Path, shard: u16) -> io::Result<Vec<SealedBlock>> {
    let dir = root.join("shards").join(shard.to_string()).join("blocks");
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut blocks = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let text = name.to_string_lossy();
        if text.ends_with(".blk") {
            blocks.push(read_block(&entry.path())?);
        }
    }
    blocks.sort_by_key(|block| block.id.local);
    let mut seen: HashSet<(NodeId, RevisionId)> = HashSet::new();
    let mut kept = Vec::with_capacity(blocks.len());
    for block in blocks.into_iter().rev() {
        let fresh = block
            .claims
            .iter()
            .filter(|claim| !seen.contains(&claim.residence_key()))
            .count();
        if fresh == 0 && !block.claims.is_empty() {
            crate::fsio::remove_file(&block_path(root, block.id))?;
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
    Ok(kept)
}

fn read_u16(file: &mut File) -> io::Result<u16> {
    let mut buf = [0u8; 2];
    file.read_exact(&mut buf)?;
    Ok(u16::from_le_bytes(buf))
}

fn read_u32(file: &mut File) -> io::Result<u32> {
    let mut buf = [0u8; 4];
    file.read_exact(&mut buf)?;
    Ok(u32::from_le_bytes(buf))
}

fn read_u64(file: &mut File) -> io::Result<u64> {
    let mut buf = [0u8; 8];
    file.read_exact(&mut buf)?;
    Ok(u64::from_le_bytes(buf))
}

fn read_u128(file: &mut File) -> io::Result<u128> {
    let mut buf = [0u8; 16];
    file.read_exact(&mut buf)?;
    Ok(u128::from_le_bytes(buf))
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
