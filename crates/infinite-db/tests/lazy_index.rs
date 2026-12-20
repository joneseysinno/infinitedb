//! D-050-46: derivation runs behind the commit, per shard, and only for the
//! kinds the reverse-index policy names.

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Polarity, Role};
use infinite_db::{
    Claim, EngineError, InfiniteDb, Kind, NodeId, OpenOptions, ReadView, ReverseIndex, RevisionId,
    SpaceId,
};

fn edge(id: u128, kind: &str, to: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new(kind),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("self"), NodeId::from_raw(id)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("to"), NodeId::from_raw(to)).with_polarity(Polarity::Head),
    ])
}

fn heads(db: &InfiniteDb, node: u128, kind: Option<&str>) -> Result<Vec<u128>, EngineError> {
    let kind = kind.map(Kind::new);
    Ok(db
        .incident(
            NodeId::from_raw(node),
            Some(Polarity::Head),
            kind.as_ref(),
            ReadView::Live,
        )?
        .into_iter()
        .map(|(id, _)| id.raw())
        .collect())
}

fn open(dir: &std::path::Path, policy: ReverseIndex) -> InfiniteDb {
    InfiniteDb::open_with(
        dir,
        OpenOptions {
            reverse_index: policy,
            ..OpenOptions::default()
        },
    )
    .unwrap()
}

#[test]
fn a_returned_commit_is_visible_to_incident_although_commit_does_not_wait() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), ReverseIndex::All);
    let session = db.open_session().unwrap();
    // Many small commits, each read back at once from the same thread.
    for n in 0..300u128 {
        db.assert_claim(&session, edge(1_000 + n, "ref", 7))
            .unwrap();
        db.commit(&session).unwrap();
        assert_eq!(heads(&db, 7, None).unwrap().len(), n as usize + 1);
    }
}

#[test]
fn only_named_kinds_get_reverse_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), ReverseIndex::only(["ref"]));
    let session = db.open_session().unwrap();
    db.assert_claim(&session, edge(10, "ref", 7)).unwrap();
    db.assert_claim(&session, edge(11, "geometry", 7)).unwrap();
    db.commit(&session).unwrap();

    assert_eq!(heads(&db, 7, None).unwrap(), vec![10]);
    assert_eq!(heads(&db, 7, Some("ref")).unwrap(), vec![10]);
    assert!(matches!(
        heads(&db, 7, Some("geometry")),
        Err(EngineError::KindNotIndexed { kind }) if kind == "geometry"
    ));
    // The forward direction needs no index: the claim names its endpoints.
    let geometry = db
        .fetch_latest(NodeId::from_raw(11), ReadView::Live)
        .unwrap();
    assert_eq!(geometry.endpoints()[1].node(), NodeId::from_raw(7));
}

#[test]
fn a_revision_into_an_unindexed_kind_retires_the_old_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), ReverseIndex::except(["geometry"]));
    let session = db.open_session().unwrap();
    db.assert_claim(&session, edge(10, "ref", 7)).unwrap();
    db.commit(&session).unwrap();
    assert_eq!(heads(&db, 7, None).unwrap(), vec![10]);
    let cut = db.seal(std::time::Duration::from_secs(10)).unwrap();

    // Same id, now a kind that is not indexed: the ref row is no longer live.
    db.assert_claim(&session, edge(10, "geometry", 7)).unwrap();
    db.commit(&session).unwrap();
    assert!(heads(&db, 7, None).unwrap().is_empty());
    // The earlier cut still sees the row it admitted.
    let sealed: Vec<u128> = db
        .incident(
            NodeId::from_raw(7),
            Some(Polarity::Head),
            None,
            ReadView::Sealed(&cut),
        )
        .unwrap()
        .into_iter()
        .map(|(id, _)| id.raw())
        .collect();
    assert_eq!(sealed, vec![10]);
}

#[test]
fn the_policy_is_not_stored_and_reopen_rebuilds_under_the_new_one() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = open(dir.path(), ReverseIndex::only(["ref"]));
        let session = db.open_session().unwrap();
        db.assert_claim(&session, edge(10, "ref", 7)).unwrap();
        db.assert_claim(&session, edge(11, "geometry", 7)).unwrap();
        db.commit(&session).unwrap();
        assert_eq!(heads(&db, 7, None).unwrap(), vec![10]);
    }
    let db = open(dir.path(), ReverseIndex::All);
    assert_eq!(heads(&db, 7, None).unwrap(), vec![10, 11]);
}

#[test]
fn concurrent_writers_on_every_shard_all_land_in_the_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), ReverseIndex::All);
    std::thread::scope(|scope| {
        for writer in 0..4u128 {
            let db = &db;
            scope.spawn(move || {
                let session = db.open_session().unwrap();
                for batch in 0..25u128 {
                    for n in 0..20u128 {
                        let id = 10_000 + writer * 1_000 + batch * 20 + n;
                        db.assert_claim(&session, edge(id, "ref", 7)).unwrap();
                    }
                    db.commit(&session).unwrap();
                }
            });
        }
    });
    let rows = heads(&db, 7, None).unwrap();
    assert_eq!(rows.len(), 4 * 25 * 20);
}

/// D-050-47: rows route by the node they index, and the partition count is
/// chosen per open. Every count gives the same answers, live and sealed,
/// including for edges that a revision points somewhere else.
#[test]
fn every_partition_count_gives_the_same_answers() {
    fn run(dir: &std::path::Path, partitions: usize) -> (Vec<Vec<u128>>, Vec<Vec<u128>>) {
        let db = InfiniteDb::open_with(
            dir,
            OpenOptions {
                index_partitions: partitions,
                ..OpenOptions::default()
            },
        )
        .unwrap();
        assert_eq!(db.inner().index_partitions(), partitions);
        let session = db.open_session().unwrap();
        // 200 edges onto 20 targets, then every third edge re-pointed.
        for n in 0..200u128 {
            db.assert_claim(&session, edge(1_000 + n, "ref", n % 20))
                .unwrap();
        }
        db.commit(&session).unwrap();
        let cut = db.seal(std::time::Duration::from_secs(10)).unwrap();
        for n in (0..200u128).step_by(3) {
            db.assert_claim(&session, edge(1_000 + n, "ref", 100 + n % 7))
                .unwrap();
        }
        db.commit(&session).unwrap();
        let read = |view: ReadView<'_>| -> Vec<Vec<u128>> {
            (0..20u128)
                .chain(100..107)
                .map(|node| {
                    let mut ids: Vec<u128> = db
                        .incident(NodeId::from_raw(node), Some(Polarity::Head), None, view)
                        .unwrap()
                        .into_iter()
                        .map(|(id, _)| id.raw())
                        .collect();
                    ids.sort_unstable();
                    ids
                })
                .collect()
        };
        (read(ReadView::Live), read(ReadView::Sealed(&cut)))
    }
    let mut answers = Vec::new();
    for partitions in [1, 3, 8, 16] {
        let dir = tempfile::tempdir().unwrap();
        answers.push(run(dir.path(), partitions));
    }
    let (live, sealed) = &answers[0];
    // The re-pointed edges left their old targets and reached the new ones.
    assert_eq!(
        live[0],
        (1_000..1_200)
            .step_by(20)
            .filter(|id| (id - 1_000) % 3 != 0)
            .collect::<Vec<_>>()
    );
    assert_eq!(sealed[0], (1_000..1_200).step_by(20).collect::<Vec<_>>());
    assert!(sealed[20..].iter().all(Vec::is_empty));
    assert!(live[20..].iter().all(|ids| !ids.is_empty()));
    for other in &answers[1..] {
        assert_eq!(other, &answers[0]);
    }
}
