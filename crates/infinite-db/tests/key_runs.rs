//! D-050-60: the tag index and scope sets past a memory budget go to sorted
//! run files. Reads answer the same as with everything in memory: live, at
//! a cut, across tag rewrites, scope moves and tombstones, after a plan
//! change, a live split and a reopen.

use std::time::Duration;

use infinite_db::index_recipe::IndexRecipe;
use infinite_db::tags::{TagId, TagSet};
use infinite_db::{Claim, InfiniteDb, Kind, NodeId, OpenOptions, ReadView, RevisionId, SpaceId};

const A: SpaceId = SpaceId(1);
const B: SpaceId = SpaceId(2);
const RECIPES: SpaceId = SpaceId(99);
const FLOOR: TagId = TagId(1);
const ZONE: TagId = TagId(2);

fn element(id: u128, scope: SpaceId, floor: u64, zone: u64, kind: &str) -> Claim {
    let mut tags = TagSet::new();
    tags.insert(FLOOR, floor);
    tags.insert(ZONE, zone);
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        scope,
        Kind::new(kind),
    )
    .with_tags(tags)
}

/// Writes, then rewrites that move tags and scopes and retire some ids.
fn load(db: &InfiniteDb, rounds: u64) {
    for round in 0..rounds {
        let session = db.open_session().unwrap();
        for i in 0..1_500u128 {
            let r = round as u128;
            let scope = if (i + r) % 5 == 0 { B } else { A };
            let kind = if i % 3 == 0 { "wall" } else { "slab" };
            let mut claim = element(1_000 + i, scope, ((i + r) % 7) as u64, (i % 4) as u64, kind);
            if round > 0 && i % 13 == round as u128 {
                claim = claim.with_tombstone(true);
            }
            db.assert_claim(&session, claim).unwrap();
            if i % 300 == 299 {
                db.commit(&session).unwrap();
            }
        }
    }
}

fn spilling() -> OpenOptions {
    OpenOptions {
        // About 200 entries per shard: many runs and merges.
        index_memory_bytes: Some(2 * 200 * 160 * 8),
        ..OpenOptions::default()
    }
}

fn answers(db: &InfiniteDb, view: ReadView<'_>) -> Vec<Vec<NodeId>> {
    let mut out = Vec::new();
    for scope in [A, B] {
        for kind in [None, Some(Kind::new("wall"))] {
            out.push(db.live_ids(scope, kind.as_ref(), view));
            for floor in 0..7 {
                out.push(db.find_by_tag(scope, kind.as_ref(), FLOOR, floor, view));
            }
            for zone in 0..4 {
                out.push(db.find_by_tag(scope, kind.as_ref(), ZONE, zone, view));
            }
        }
    }
    out
}

fn query_ids(db: &InfiniteDb, scope: SpaceId) -> Vec<(NodeId, RevisionId)> {
    db.inner()
        .query(scope)
        .into_iter()
        .map(|claim| (claim.id(), claim.revision()))
        .collect()
}

#[test]
fn spilled_tag_and_scope_indexes_answer_the_same() {
    let plain_dir = tempfile::tempdir().unwrap();
    let plain = InfiniteDb::open(plain_dir.path()).unwrap();
    load(&plain, 4);
    let want_live = answers(&plain, ReadView::Live);

    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open_with(dir.path(), spilling()).unwrap();
    load(&db, 4);
    let runs = db.inner().index_runs();
    assert!(runs.key_runs > 0 && runs.key_entries > 0, "{runs:?}");
    assert_eq!(answers(&db, ReadView::Live), want_live);
    // Revisions differ between the two databases; compare which ids.
    let ids = |v: Vec<(NodeId, RevisionId)>| v.into_iter().map(|(id, _)| id).collect::<Vec<_>>();
    assert_eq!(ids(query_ids(&db, A)), ids(query_ids(&plain, A)));

    // A sealed cut reads the same as the live view right after it.
    let cut = db.seal(Duration::from_secs(30)).unwrap();
    assert_eq!(answers(&db, ReadView::Sealed(&cut)), want_live);

    // A live split keeps the answers.
    db.inner().split_live(0).unwrap();
    assert_eq!(answers(&db, ReadView::Live), want_live);

    // A plan change rebuilds with spilling, and the answers stay.
    let session = db.open_session().unwrap();
    let recipe = IndexRecipe::new().with_tags([FLOOR]).with_scopes([A]);
    db.assert_claim(&session, recipe.claim(NodeId::from_raw(0xFEED), RECIPES))
        .unwrap();
    db.commit(&session).unwrap();
    db.inner().wait_index_plan(Duration::from_secs(30)).unwrap();
    assert_eq!(answers(&db, ReadView::Live), want_live);
    drop(db);

    // A reopen rebuilds the runs from the ledger.
    let db = InfiniteDb::open_with(dir.path(), spilling()).unwrap();
    assert_eq!(answers(&db, ReadView::Live), want_live);
    drop(db);
    let db = InfiniteDb::open(dir.path()).unwrap();
    assert_eq!(answers(&db, ReadView::Live), want_live);
}
