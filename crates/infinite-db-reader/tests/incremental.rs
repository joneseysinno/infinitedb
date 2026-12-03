//! Feed rebuilds, the seal cache, and physical independence (R21–R22).

use std::collections::BTreeSet;
use std::time::Duration;

use infinite_db::catalog::CompactionPolicy;
use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Kind, Role};
use infinite_db::session::VersionVector;
use infinite_db::{FeedError, InfiniteDb, OpenOptions, SealedCut};
use infinite_db_reader::cache::SealCache;
use infinite_db_reader::claim_graph::ClaimGraph;
use infinite_db_reader::family::graph::simple_graph;
use infinite_db_reader::incremental::{FeedAction, IncrementalGraph, on_feed_error};
use infinite_db_reader::profile::Profile;
use infinite_db_reader::source::{CutSource, latest};

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn link(edge: u128, left: u128, right: u128, revision: u64) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(revision),
        SpaceId(1),
        Kind::new("link"),
    )
    .with_endpoints(vec![
        Endpoint::new(Role::new("n"), id(left)),
        Endpoint::new(Role::new("n"), id(right)),
    ])
}

fn edge_keys(graph: &ClaimGraph) -> Vec<(NodeId, Vec<NodeId>, u64)> {
    graph
        .edges()
        .into_iter()
        .map(|edge| (edge.id, edge.endpoint_key(), edge.weight))
        .collect()
}

#[test]
fn chunked_applies_match_a_cold_merge() {
    let mut all = Vec::new();
    for n in 1..40 {
        all.push(link(n, n, n + 1, 1));
    }
    all.push(link(3, 3, 4, 2));
    all.push(
        link(7, 7, 8, 1)
            .with_tombstone(true)
            .at_revision(RevisionId::legacy(3)),
    );
    let mut view = IncrementalGraph::from_claims(Profile::hypergraph(), Vec::new());
    for chunk in all.chunks(7) {
        view.apply(chunk);
    }
    let cold = IncrementalGraph::from_claims(Profile::hypergraph(), all.clone());
    assert_eq!(edge_keys(&view.view()), edge_keys(&cold.view()));
    assert_eq!(
        edge_keys(&view.view()),
        edge_keys(&ClaimGraph::from_claims(
            &latest(&all),
            &Profile::hypergraph()
        ))
    );
}

#[test]
fn a_saved_cursor_reopens_onto_the_later_cut() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claims(&session, vec![link(1, 1, 2, 1), link(2, 2, 3, 1)])
        .unwrap();
    db.commit(&session).unwrap();
    let early = db.seal(Duration::from_secs(5)).unwrap();
    let view = IncrementalGraph::bootstrap(&db, Profile::hypergraph(), &early).unwrap();
    let cursor = dir.path().join("cursor.bin");
    view.save_cursor(&cursor).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, link(3, 3, 4, 1)).unwrap();
    db.commit(&session).unwrap();
    let later = db.seal(Duration::from_secs(5)).unwrap();
    let resumed = IncrementalGraph::resume(&db, Profile::hypergraph(), &cursor, &later).unwrap();
    let cold = IncrementalGraph::bootstrap(&db, Profile::hypergraph(), &later).unwrap();
    assert_eq!(edge_keys(&resumed.view()), edge_keys(&cold.view()));
    assert!(edge_keys(&resumed.view()).len() >= edge_keys(&view.view()).len());
}

#[test]
fn feed_errors_ask_for_a_rebuild() {
    let behind = FeedError::BehindRetention {
        oldest_available: VersionVector::default(),
    };
    assert_eq!(on_feed_error(&behind), FeedAction::Rebuild);
    assert_eq!(on_feed_error(&FeedError::NotCaughtUp), FeedAction::Rebuild);
}

#[test]
fn the_seal_cache_never_serves_another_cut_and_evicts_lru() {
    let low = SealedCut::at_ceiling(RevisionId::legacy(1));
    let high = SealedCut::at_ceiling(RevisionId::legacy(2));
    let mut cache = SealCache::new(1);
    cache.insert("graph", 1, &low, 10u32);
    assert_eq!(cache.get("graph", 1, &low).copied(), Some(10));
    assert_eq!(cache.get("graph", 1, &high), None);
    cache.insert("graph", 1, &high, 20);
    assert_eq!(cache.get("graph", 1, &low), None);
    assert_eq!(cache.get("graph", 1, &high).copied(), Some(20));
}

#[test]
fn a_sealed_answer_survives_compaction_reopen_and_reshard() {
    let dir = tempfile::tempdir().unwrap();
    let (cut, before) = {
        let db = InfiniteDb::open(dir.path()).unwrap();
        let session = db.open_session().unwrap();
        db.assert_claims(&session, vec![link(1, 1, 2, 1), link(2, 2, 3, 1)])
            .unwrap();
        db.commit(&session).unwrap();
        let cut = db.seal(Duration::from_secs(5)).unwrap();
        let before = read_edges(&db, &cut);
        let session = db.open_session().unwrap();
        db.assert_claim(&session, link(3, 8, 9, 1)).unwrap();
        db.commit(&session).unwrap();
        db.inner().compact(CompactionPolicy::KeepAll).unwrap();
        db.inner().drop_indexes().unwrap();
        db.inner().rebuild_indexes().unwrap();
        let _ = db.seal(Duration::from_secs(5)).unwrap();
        (cut, before)
    };
    let db = InfiniteDb::open(dir.path()).unwrap();
    assert_eq!(read_edges(&db, &cut), before);
    let exported = db.inner().export_claims();
    let other_dir = tempfile::tempdir().unwrap();
    let options = OpenOptions {
        shard_count: 3,
        ..OpenOptions::default()
    };
    let other = InfiniteDb::open_with(other_dir.path(), options).unwrap();
    other.inner().merge_claims(exported.clone()).unwrap();
    let ceiling = SealedCut::at_ceiling(RevisionId::legacy(u64::MAX));
    let from_export = simple_graph(&latest(&exported), &Profile::graph(), &ceiling);
    let copied = other.inner().export_claims();
    let from_copy = simple_graph(&latest(&copied), &Profile::graph(), &ceiling);
    assert_eq!(
        from_export.value().graph().edges().len(),
        from_copy.value().graph().edges().len()
    );
    assert!(from_copy.value().graph().edges().len() >= before.len());
}

fn read_edges(db: &InfiniteDb, cut: &SealedCut) -> BTreeSet<(BTreeSet<NodeId>, u64)> {
    let claims = CutSource {
        cut: cut.clone(),
        scopes: None,
    }
    .load(db)
    .unwrap();
    simple_graph(&claims, &Profile::graph(), cut)
        .value()
        .graph()
        .edges()
        .into_iter()
        .map(|edge| (edge.ends.iter().map(|end| end.node).collect(), edge.weight))
        .collect()
}
