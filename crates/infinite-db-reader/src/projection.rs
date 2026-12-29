//! Derived indexes kept current from the claim feed (INV-R-REBUILD).
//!
//! A projection extracts zero or more keys from each latest live claim.
//! The join is the same lattice as [`crate::incremental::IncrementalGraph`]:
//! tombstones stay in the join and drop out of the index. Resume restores
//! the lattice and rebuilds the index with the caller's extractor.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use infinite_db::claim::Claim;
use infinite_db::sealed_cut::SealedCut;
use infinite_db::session::VersionVector;
use infinite_db::{ClaimOrder, InfiniteDb, NodeId};

use crate::ReaderError;
use crate::incremental::{
    FeedAction, atomic_write, decode_combined_magic, encode_cursor, encode_lattice, load_saved,
    on_feed_error,
};
use crate::source::join_claim;

/// A key index over latest live claims.
pub struct Projection<K, F> {
    extract: F,
    by_id: BTreeMap<NodeId, Claim>,
    keys_of: BTreeMap<NodeId, Vec<K>>,
    index: BTreeMap<K, BTreeSet<NodeId>>,
    cursor: VersionVector,
    order: ClaimOrder,
}

impl<K, F> Projection<K, F>
where
    K: Ord + Clone,
    F: Fn(&Claim) -> Vec<K>,
{
    fn empty(extract: F) -> Self {
        Self {
            extract,
            by_id: BTreeMap::new(),
            keys_of: BTreeMap::new(),
            index: BTreeMap::new(),
            cursor: VersionVector::default(),
            order: ClaimOrder::default(),
        }
    }

    /// Cold build at `cut`.
    pub fn bootstrap(db: &InfiniteDb, cut: &SealedCut, extract: F) -> Result<Self, ReaderError> {
        let (base, _) = db.bootstrap(cut)?;
        let mut projection = Self::from_claims_in(extract, base, db.inner().claim_order());
        projection.cursor = cut.vector().clone();
        Ok(projection)
    }

    /// Build from claims the caller already has.
    ///
    /// [`Self::from_claims_in`] is for claims of a ledger that imports from
    /// others.
    pub fn from_claims(extract: F, claims: Vec<Claim>) -> Self {
        Self::from_claims_in(extract, claims, ClaimOrder::default())
    }

    /// [`Self::from_claims`] in the order of the ledger the claims are from,
    /// `db.claim_order()`, which later chunks are merged by too (D-R20).
    pub fn from_claims_in(extract: F, claims: Vec<Claim>, order: ClaimOrder) -> Self {
        let mut projection = Self::empty(extract);
        projection.order = order;
        projection.apply_chunk(&claims);
        projection
    }

    /// Merge one feed chunk. Only changed ids rewrite index rows.
    pub fn apply_chunk(&mut self, chunk: &[Claim]) -> Vec<NodeId> {
        let mut changed = Vec::new();
        for claim in chunk {
            let seen = self
                .cursor
                .get(claim.session())
                .unwrap_or(infinite_db::RevisionId::ZERO);
            if claim.revision() > seen {
                self.cursor.insert(claim.session(), claim.revision());
            }
            if !join_claim(&mut self.by_id, claim, &self.order) {
                continue;
            }
            self.reindex(claim.id());
            changed.push(claim.id());
        }
        changed.sort();
        changed.dedup();
        changed
    }

    /// Live ids currently filed under `key`, sorted.
    pub fn ids(&self, key: &K) -> Vec<NodeId> {
        self.index
            .get(key)
            .map(|ids| ids.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Ids under `key` whose latest claim `cut` admits.
    pub fn ids_sealed(&self, key: &K, cut: &SealedCut) -> Vec<NodeId> {
        self.ids(key)
            .into_iter()
            .filter(|id| {
                self.by_id
                    .get(id)
                    .is_some_and(|claim| !claim.tombstone() && cut.admits(claim))
            })
            .collect()
    }

    /// Cursor past the last applied revision.
    pub fn cursor(&self) -> &VersionVector {
        &self.cursor
    }

    /// Persist the cursor and the claim join as one file.
    pub fn save_cursor(&self, path: &Path) -> std::io::Result<()> {
        let cursor = encode_cursor(&self.cursor);
        let lattice = encode_lattice(self.by_id.values());
        let mut bytes = Vec::with_capacity(8 + cursor.len() + lattice.len());
        bytes.extend_from_slice(b"IDP2");
        bytes.extend_from_slice(&(cursor.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&cursor);
        bytes.extend_from_slice(&(lattice.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&lattice);
        atomic_write(path, &bytes)
    }

    /// Load a cursor and pull whatever the feed still has.
    pub fn resume(
        db: &InfiniteDb,
        path: &Path,
        cut: &SealedCut,
        extract: F,
    ) -> Result<Self, ReaderError> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Self::bootstrap(db, cut, extract);
            }
            Err(err) => return Err(ReaderError::Io(err)),
        };
        if !bytes.starts_with(b"IDP2") && db.inner().claim_order().has_imports() {
            // Saved by a reader that settled ties in another way (D-R20).
            return Self::bootstrap(db, cut, extract);
        }
        let marked = [b"IDP2", b"IDP1"].into_iter();
        let mut marked = marked.filter(|magic| bytes.starts_with(*magic));
        let (cursor, saved) = if let Some(magic) = marked.next() {
            decode_combined_magic(&bytes, magic)?
        } else {
            match load_saved(path) {
                Ok(loaded) => loaded,
                Err(ReaderError::BadEncoding(_)) => return Self::bootstrap(db, cut, extract),
                Err(err) => return Err(err),
            }
        };
        match db.subscribe(&cursor) {
            Ok(mut stream) => {
                let mut projection = Self::from_claims_in(extract, saved, db.inner().claim_order());
                projection.cursor = cursor;
                projection.apply_chunk(&stream.next_chunk(usize::MAX));
                Ok(projection)
            }
            Err(err) => match on_feed_error(&err) {
                FeedAction::Rebuild => Self::bootstrap(db, cut, extract),
                FeedAction::Apply => Err(err.into()),
            },
        }
    }

    fn reindex(&mut self, id: NodeId) {
        if let Some(old) = self.keys_of.remove(&id) {
            for key in old {
                if let Some(ids) = self.index.get_mut(&key) {
                    ids.remove(&id);
                    if ids.is_empty() {
                        self.index.remove(&key);
                    }
                }
            }
        }
        let Some(claim) = self.by_id.get(&id) else {
            return;
        };
        if claim.tombstone() {
            return;
        }
        let mut keys = (self.extract)(claim);
        keys.sort();
        keys.dedup();
        for key in &keys {
            self.index.entry(key.clone()).or_default().insert(id);
        }
        self.keys_of.insert(id, keys);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use infinite_db::{Kind, RevisionId, SpaceId};

    fn item(id: u128, key: &str) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("item"),
        )
        .with_payload(key.as_bytes().to_vec())
    }

    fn key_of(claim: &Claim) -> Vec<String> {
        vec![String::from_utf8_lossy(claim.payload()).into_owned()]
    }

    #[test]
    fn apply_matches_rebuild_and_tombstone_drops_keys() {
        let claims = vec![item(1, "a"), item(2, "b"), item(3, "a")];
        let mut live = Projection::from_claims(key_of, Vec::new());
        live.apply_chunk(&claims[..2]);
        live.apply_chunk(&claims[2..]);
        let cold = Projection::from_claims(key_of, claims.clone());
        assert_eq!(live.ids(&"a".into()), cold.ids(&"a".into()));
        assert_eq!(
            live.ids(&"a".into()),
            vec![NodeId::from_raw(1), NodeId::from_raw(3)]
        );

        let gone = item(1, "a")
            .with_tombstone(true)
            .at_revision(RevisionId::legacy(2));
        live.apply_chunk(std::slice::from_ref(&gone));
        assert_eq!(live.ids(&"a".into()), vec![NodeId::from_raw(3)]);
    }

    #[test]
    fn owner_and_key_lookup_does_not_scan() {
        fn owner_key(claim: &Claim) -> Vec<(u128, String)> {
            let Some(owner) = claim.endpoints().first().map(|end| end.node().raw()) else {
                return Vec::new();
            };
            vec![(owner, String::from_utf8_lossy(claim.payload()).into_owned())]
        }
        let value = |id: u128, owner: u128, key: &str| {
            Claim::new(
                NodeId::from_raw(id),
                RevisionId::legacy(1),
                SpaceId(1),
                Kind::new("value"),
            )
            .with_payload(key.as_bytes().to_vec())
            .with_endpoints(vec![infinite_db::claim::Endpoint::new(
                infinite_db::kind::Role::new("owner"),
                NodeId::from_raw(owner),
            )])
        };
        let projection = Projection::from_claims(
            owner_key,
            vec![value(10, 1, "fc"), value(11, 1, "fy"), value(12, 2, "fc")],
        );
        assert_eq!(
            projection.ids(&(1, "fc".into())),
            vec![NodeId::from_raw(10)]
        );
        assert_eq!(
            projection.ids(&(2, "fc".into())),
            vec![NodeId::from_raw(12)]
        );
        assert!(projection.ids(&(1, "missing".into())).is_empty());
    }

    #[test]
    fn resume_after_save_matches_a_cold_build() {
        let dir = tempfile::tempdir().unwrap();
        let db = InfiniteDb::open(dir.path()).unwrap();
        let session = db.open_session().unwrap();
        db.assert_claim(&session, item(1, "a")).unwrap();
        db.commit(&session).unwrap();
        let cut = db.seal(std::time::Duration::from_secs(5)).unwrap();
        let projection = Projection::bootstrap(&db, &cut, key_of).unwrap();
        let path = dir.path().join("projection.bin");
        projection.save_cursor(&path).unwrap();

        let session = db.open_session().unwrap();
        db.assert_claim(&session, item(2, "a")).unwrap();
        db.commit(&session).unwrap();
        let later = db.seal(std::time::Duration::from_secs(5)).unwrap();
        let resumed = Projection::resume(&db, &path, &later, key_of).unwrap();
        let cold = Projection::bootstrap(&db, &later, key_of).unwrap();
        assert_eq!(resumed.ids(&"a".into()), cold.ids(&"a".into()));
        assert_eq!(
            resumed.ids_sealed(&"a".into(), &later),
            cold.ids(&"a".into())
        );
    }
}
