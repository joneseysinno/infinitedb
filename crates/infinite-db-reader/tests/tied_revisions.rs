//! Two ledgers with the same claims give the same lenses, also when two
//! changes of one record have the same time (D-R20).
#![cfg(all(feature = "incremental", feature = "higraph"))]

use std::collections::BTreeMap;
use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, KIND_PLACE, Polarity, Role};
use infinite_db::replica::{ImportBatch, ReplicaId, Writer};
use infinite_db::{Claim, HlcStamp, InfiniteDb, Kind, NodeId, RevisionId, SessionId, SpaceId};
use infinite_db_reader::incremental::IncrementalGraph;
use infinite_db_reader::{CutSource, FeedSource, Profile, Projection, admit, admit_in};

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn link(raw: u128, from: u128, to: u128) -> Claim {
    Claim::new(id(raw), RevisionId::ZERO, SpaceId(1), Kind::new("link"))
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("from"), id(from)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("to"), id(to)).with_polarity(Polarity::Head),
        ])
}

/// A room on a floor.
fn room(floor: u128) -> Claim {
    Claim::new(id(2), RevisionId::ZERO, SpaceId(1), Kind::new(KIND_PLACE))
        .with_directionality(Directionality::Directed)
        .with_endpoints(link(2, floor, 50).endpoints().to_vec())
}

/// A link and a room as a third ledger wrote them.
fn start(claims: Vec<Claim>) -> ImportBatch {
    let writer = Writer {
        replica: ReplicaId(77),
        session: SessionId(1),
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let stamped = claims.into_iter().zip(1..).map(|(claim, sequence)| {
        claim.at_revision(RevisionId::from_stamp(HlcStamp {
            // Its clock is a day ahead, so the next edits stamp just above.
            physical_ms: now.as_millis() as u64 + 86_400_000,
            logical: sequence as u16,
            session: 1,
            sequence,
        }))
    });
    ImportBatch {
        source: writer.replica,
        writers: BTreeMap::from([(SessionId(1), writer)]),
        claims: stamped.collect(),
    }
}

fn exchange(a: &InfiniteDb, b: &InfiniteDb) {
    let send = |db: &InfiniteDb| db.inner().export_batch(db.inner().export_claims()).unwrap();
    let (to_b, to_a) = (send(a), send(b));
    b.inner().import_batch(to_b).unwrap();
    a.inner().import_batch(to_a).unwrap();
}

/// What a claim says, without the revision, whose session is local.
fn says(claims: &[Claim]) -> Vec<(NodeId, Vec<NodeId>)> {
    let ends = |claim: &Claim| claim.endpoints().iter().map(Endpoint::node).collect();
    claims
        .iter()
        .map(|claim| (claim.id(), ends(claim)))
        .collect()
}

#[test]
fn lenses_agree_on_two_ledgers_after_a_tie() {
    for _ in 0..4 {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let [a, b] = [0, 1].map(|at: usize| InfiniteDb::open(dirs[at].path()).unwrap());
        let batch = start(vec![link(1, 10, 11), room(100)]);
        let mut kept = Vec::new();
        for (db, to, floor) in [(&a, 12, 101), (&b, 13, 102)] {
            db.inner().import_batch(batch.clone()).unwrap();
            let session = db.open_session().unwrap();
            db.assert_claims(&session, vec![link(1, 10, to)]).unwrap();
            db.inner().assert_claim(&session, room(floor)).unwrap();
            db.commit(&session).unwrap();
            let cut = db.seal(Duration::from_secs(5)).unwrap();
            let graph = IncrementalGraph::bootstrap(db, Profile::graph(), &cut).unwrap();
            let feed = FeedSource::bootstrap(db, &cut).unwrap();
            kept.push((graph, feed));
        }
        exchange(&a, &b);
        let mut seen = Vec::new();
        for (at, db) in [&a, &b].into_iter().enumerate() {
            let cut = db.seal(Duration::from_secs(5)).unwrap();
            let (graph, feed) = &mut kept[at];
            // The lenses hear of the other ledger's edits from the feed.
            let chunk = db.subscribe(&feed.cursor).unwrap().next_chunk(usize::MAX);
            assert!(!chunk.is_empty());
            feed.apply_chunk(&chunk);
            graph.apply(&chunk);

            let whole = CutSource {
                cut: cut.clone(),
                scopes: None,
            };
            let scoped = CutSource {
                cut: cut.clone(),
                scopes: Some(vec![SpaceId(1)]),
            };
            let loaded = whole.load(db).unwrap();
            assert_eq!(says(&loaded), says(&scoped.load(db).unwrap()));
            assert_eq!(says(&loaded), says(&feed.claims));
            let every = db.inner().export_claims();
            let order = db.inner().claim_order();
            assert_eq!(says(&loaded), says(&admit_in(&every, &cut, &order)));
            assert_eq!(admit(&every, &cut).len(), loaded.len());

            // Saved and read back, and from a file of an earlier reader.
            let path = dirs[at].path().join("graph.cursor");
            graph.save_cursor(&path).unwrap();
            let resumed = IncrementalGraph::resume(db, Profile::graph(), &path, &cut).unwrap();
            assert_eq!(resumed.bootstraps(), 0);
            let mut old = std::fs::read(&path).unwrap();
            old[..4].copy_from_slice(b"IDR1");
            std::fs::write(&path, old).unwrap();
            let rebuilt = IncrementalGraph::resume(db, Profile::graph(), &path, &cut).unwrap();
            assert_eq!(rebuilt.bootstraps(), 1);

            let ends = |claim: &Claim| claim.endpoints().iter().map(Endpoint::node).collect();
            let by_end = Projection::bootstrap(db, &cut, ends).unwrap();
            let filed: Vec<_> = (10..=13)
                .chain(100..=102)
                .map(|n| by_end.ids(&id(n)))
                .collect();
            let graphs =
                [&*graph, &resumed, &rebuilt].map(|graph| format!("{:?}", graph.view().edges()));
            assert_eq!(graphs[0], graphs[1]);
            assert_eq!(graphs[0], graphs[2]);
            seen.push((says(&loaded), filed));
        }
        assert_eq!(seen[0], seen[1]);
    }
}
