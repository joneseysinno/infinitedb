//! Shard routing as a suffix trie over the mixed id (D-050-48).
//!
//! A shard is a leaf `(residue, depth)`: an id belongs to it when
//! `mix(id) mod (base << depth) == residue`. Splitting a leaf makes
//! `(residue, depth + 1)` and `(residue + (base << depth), depth + 1)`, so a
//! split looks at one more bit and nothing outside that leaf moves.
//!
//! `mix` is the hash `hash(id) % shard_count` always used, so every database
//! made before this module is the depth-0 level of the trie with
//! `base = shard_count`, and converts by writing `meta/routing.bin`.
//!
//! A leaf also carries a `shard` id: the name of its files under `shards/`.
//! Ids are never reused, so a file name never changes meaning.

use crate::sealed::{self, Root};
use std::io;
use std::path::PathBuf;

use crate::ids::NodeId;

const MAGIC: &[u8; 8] = b"IDB_RTE1";
const FILE_NAME: &str = "routing.bin";
/// The directory has `base << max_depth` slots. 2^22 slots is 16 MiB.
pub const MAX_SLOTS: u64 = 1 << 22;

/// How an id becomes the number the trie reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme {
    /// `id.raw() * 0x9E37_79B9_7F4A_7C15`, truncated to `usize`: the hash
    /// every database before D-050-48 used. It reads only the low bits of
    /// the id; see the design note on `Mix128`.
    Legacy64,
}

impl Scheme {
    fn code(self) -> u8 {
        match self {
            Scheme::Legacy64 => 0,
        }
    }

    fn from_code(code: u8) -> io::Result<Self> {
        match code {
            0 => Ok(Scheme::Legacy64),
            other => Err(invalid(format!("routing.bin names unknown scheme {other}"))),
        }
    }

    pub fn mix(self, id: NodeId) -> u64 {
        match self {
            // Exactly `shard_index`: truncate to usize first, so a 32-bit
            // target routes as it always did.
            Scheme::Legacy64 => (id.raw().wrapping_mul(0x9E37_79B9_7F4A_7C15) as usize) as u64,
        }
    }
}

/// One shard: the ids with `mix mod (base << depth) == residue`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Leaf {
    pub residue: u64,
    pub depth: u8,
    pub shard: u16,
}

/// The live leaves and a directory that maps a mixed id to one of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Router {
    scheme: Scheme,
    base: u64,
    epoch: u64,
    /// Sorted by shard id. A position in this list is a position in
    /// `Database::shards`.
    leaves: Vec<Leaf>,
    max_depth: u8,
    /// `base << max_depth` slots, each a position in `leaves`.
    directory: Vec<u32>,
}

impl Router {
    /// `base` shards, shard `r` holding residue `r`: the layout of every
    /// database routed by `hash % base`.
    pub fn modulo(base: usize) -> Self {
        let base = base.max(1) as u64;
        let leaves = (0..base)
            .map(|residue| Leaf {
                residue,
                depth: 0,
                shard: residue as u16,
            })
            .collect();
        Self::build(Scheme::Legacy64, base, 1, leaves).expect("a depth-0 trie is complete")
    }

    fn build(scheme: Scheme, base: u64, epoch: u64, mut leaves: Vec<Leaf>) -> io::Result<Self> {
        if base == 0 || leaves.is_empty() {
            return Err(invalid("routing has no shards"));
        }
        leaves.sort_by_key(|leaf| leaf.shard);
        let max_depth = leaves.iter().map(|leaf| leaf.depth).max().unwrap_or(0);
        let slots = base
            .checked_shl(u32::from(max_depth))
            .filter(|slots| *slots <= MAX_SLOTS && *slots >> max_depth == base)
            .ok_or_else(|| invalid("routing is deeper than the directory allows"))?;
        let mut directory = vec![u32::MAX; slots as usize];
        for (position, leaf) in leaves.iter().enumerate() {
            let modulus = base << leaf.depth;
            if leaf.residue >= modulus {
                return Err(invalid("a leaf's residue is outside its depth"));
            }
            let mut slot = leaf.residue;
            while slot < slots {
                if directory[slot as usize] != u32::MAX {
                    return Err(invalid("two leaves claim the same ids"));
                }
                directory[slot as usize] = position as u32;
                slot += modulus;
            }
        }
        if directory.contains(&u32::MAX) {
            return Err(invalid("some ids have no leaf"));
        }
        let mut shards: Vec<u16> = leaves.iter().map(|leaf| leaf.shard).collect();
        shards.dedup();
        if shards.len() != leaves.len() {
            return Err(invalid("two leaves share a shard id"));
        }
        Ok(Self {
            scheme,
            base,
            epoch,
            leaves,
            max_depth,
            directory,
        })
    }

    /// The position, in `leaves()` and in the database's shard list, of the
    /// shard that holds `id`.
    #[inline]
    pub fn route(&self, id: NodeId) -> usize {
        let mixed = self.scheme.mix(id);
        self.directory[(mixed % self.directory.len() as u64) as usize] as usize
    }

    pub fn leaves(&self) -> &[Leaf] {
        &self.leaves
    }

    pub fn len(&self) -> usize {
        self.leaves.len()
    }

    pub fn is_empty(&self) -> bool {
        self.leaves.is_empty()
    }

    pub fn base(&self) -> usize {
        self.base as usize
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn scheme(&self) -> Scheme {
        self.scheme
    }

    /// The shard id (file name) at `position`.
    pub fn shard_id(&self, position: usize) -> u16 {
        self.leaves[position].shard
    }

    /// The position of shard id `shard`, if it is a live leaf.
    pub fn position(&self, shard: u16) -> Option<usize> {
        self.leaves
            .binary_search_by_key(&shard, |leaf| leaf.shard)
            .ok()
    }

    /// The router after splitting `shard` into `low` (same residue) and
    /// `high` (residue plus `base << depth`). Every id outside `shard`
    /// routes as before.
    pub fn split(&self, shard: u16, low: u16, high: u16) -> io::Result<Self> {
        let position = self
            .position(shard)
            .ok_or_else(|| invalid(format!("shard {shard} is not a live leaf")))?;
        if low == high || self.position(low).is_some() || self.position(high).is_some() {
            return Err(invalid("split children need two new shard ids"));
        }
        let parent = self.leaves[position];
        let depth = parent
            .depth
            .checked_add(1)
            .ok_or_else(|| invalid("leaf is at the deepest level"))?;
        let mut leaves = self.leaves.clone();
        leaves.remove(position);
        leaves.push(Leaf {
            residue: parent.residue,
            depth,
            shard: low,
        });
        leaves.push(Leaf {
            residue: parent.residue + (self.base << parent.depth),
            depth,
            shard: high,
        });
        Self::build(self.scheme, self.base, self.epoch + 1, leaves)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::with_capacity(32 + self.leaves.len() * 11);
        body.extend_from_slice(MAGIC);
        body.push(self.scheme.code());
        body.extend_from_slice(&self.base.to_le_bytes());
        body.extend_from_slice(&self.epoch.to_le_bytes());
        body.extend_from_slice(&(self.leaves.len() as u32).to_le_bytes());
        for leaf in &self.leaves {
            body.extend_from_slice(&leaf.residue.to_le_bytes());
            body.push(leaf.depth);
            body.extend_from_slice(&leaf.shard.to_le_bytes());
        }
        let sum = blake3::hash(&body);
        body.extend_from_slice(&sum.as_bytes()[..8]);
        body
    }

    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < 8 + 1 + 8 + 8 + 4 + 8 || &bytes[..8] != MAGIC {
            return Err(invalid("routing.bin has no routing header"));
        }
        let (body, sum) = bytes.split_at(bytes.len() - 8);
        if &blake3::hash(body).as_bytes()[..8] != sum {
            return Err(invalid("routing.bin checksum mismatch"));
        }
        let mut at = 8;
        let mut take = |n: usize| -> io::Result<&[u8]> {
            let part = body
                .get(at..at + n)
                .ok_or_else(|| invalid("routing.bin is truncated"))?;
            at += n;
            Ok(part)
        };
        let scheme = Scheme::from_code(take(1)?[0])?;
        let base = u64::from_le_bytes(take(8)?.try_into().unwrap());
        let epoch = u64::from_le_bytes(take(8)?.try_into().unwrap());
        let count = u32::from_le_bytes(take(4)?.try_into().unwrap()) as usize;
        let mut leaves = Vec::with_capacity(count.min(1 << 16));
        for _ in 0..count {
            let residue = u64::from_le_bytes(take(8)?.try_into().unwrap());
            let depth = take(1)?[0];
            let shard = u16::from_le_bytes(take(2)?.try_into().unwrap());
            leaves.push(Leaf {
                residue,
                depth,
                shard,
            });
        }
        if at != body.len() {
            return Err(invalid("routing.bin has trailing bytes"));
        }
        Self::build(scheme, base, epoch, leaves)
    }
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub fn path(root: &(impl Root + ?Sized)) -> PathBuf {
    root.path().join("meta").join(FILE_NAME)
}

/// The stored router, if the database has one.
pub fn read(root: &(impl Root + ?Sized)) -> io::Result<Option<Router>> {
    let path = path(root);
    if !path.exists() {
        return Ok(None);
    }
    Router::decode(&sealed::read_whole(root, &path)?).map(Some)
}

/// Replace `routing.bin` atomically. The rename is the commit point of a
/// split.
pub fn write(root: &(impl Root + ?Sized), router: &Router) -> io::Result<()> {
    sealed::write_whole(root, &path(root), &router.encode())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::write_queue::shard_index;

    fn ids() -> impl Iterator<Item = NodeId> {
        (0..20_000u128)
            .map(|n| NodeId::from_raw(n.wrapping_mul(0x0123_4567_89AB_CDEF_1357) ^ (n << 64)))
    }

    #[test]
    fn a_depth_zero_router_routes_exactly_like_modulo() {
        for base in [1usize, 3, 6, 8, 16] {
            let router = Router::modulo(base);
            for id in ids() {
                assert_eq!(router.route(id), shard_index(id, base));
            }
        }
    }

    #[test]
    fn a_split_moves_only_the_split_shards_ids() {
        for base in [6usize, 8] {
            let before = Router::modulo(base);
            let after = before.split(3, 100, 101).unwrap();
            assert_eq!(after.len(), base + 1);
            let mut low = 0;
            let mut high = 0;
            for id in ids() {
                let old = before.shard_id(before.route(id));
                let new = after.shard_id(after.route(id));
                if old == 3 {
                    assert!(new == 100 || new == 101, "id left its parent: {new}");
                    if new == 100 { low += 1 } else { high += 1 }
                } else {
                    assert_eq!(old, new, "an id outside the split moved");
                }
            }
            assert!(low > 0 && high > 0, "both children get ids: {low} {high}");
        }
    }

    #[test]
    fn uneven_depths_route_every_id_to_one_leaf() {
        let router = Router::modulo(8)
            .split(5, 8, 9)
            .unwrap()
            .split(9, 10, 11)
            .unwrap()
            .split(0, 12, 13)
            .unwrap();
        assert_eq!(router.len(), 11);
        assert_eq!(router.epoch(), 4);
        for id in ids() {
            let leaf = router.leaves()[router.route(id)];
            let mixed = Scheme::Legacy64.mix(id);
            assert_eq!(mixed % (8u64 << leaf.depth), leaf.residue);
        }
    }

    #[test]
    fn encode_round_trips_and_detects_damage() {
        let router = Router::modulo(6).split(2, 6, 7).unwrap();
        let bytes = router.encode();
        assert_eq!(Router::decode(&bytes).unwrap(), router);
        let mut bad = bytes.clone();
        bad[20] ^= 1;
        assert!(Router::decode(&bad).is_err());
        assert!(Router::decode(&bytes[..bytes.len() - 1]).is_err());
    }

    #[test]
    fn split_refuses_reused_or_missing_ids() {
        let router = Router::modulo(4);
        assert!(router.split(9, 10, 11).is_err());
        assert!(router.split(1, 2, 10).is_err());
        assert!(router.split(1, 10, 10).is_err());
    }
}
