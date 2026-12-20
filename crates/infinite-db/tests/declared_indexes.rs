//! D-050-56, D-050-57: indexes are declared by `index_recipe` claims. Only
//! what a live recipe names is indexed; with none, everything is, as
//! before. A plan change settles in the background. An index makes a read
//! faster, never different, before and after it is built.

use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::index_recipe::{IndexRecipe, KIND_INDEX_RECIPE};
use infinite_db::kind::{Directionality, Polarity, Role};
use infinite_db::tags::{TagId, TagSet};
use infinite_db::{
    Claim, EngineError, InfiniteDb, Kind, NodeId, ReadView, ReverseIndex, RevisionId, SpaceId,
};

const SCOPE: SpaceId = SpaceId(1);
const STOREY: TagId = TagId(2);
const STEP: TagId = TagId(1);
const RECIPE: u128 = 0xFEED;
/// Recipes live in their own scope, out of the element scope's answers.
const RECIPES: SpaceId = SpaceId(99);

fn element(id: u128, kind: &str, storey: u64, container: u128) -> Claim {
    let mut tags = TagSet::new();
    tags.insert(STEP, id as u64);
    tags.insert(STOREY, storey);
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SCOPE,
        Kind::new(kind),
    )
    .with_tags(tags)
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("self"), NodeId::from_raw(id)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("in"), NodeId::from_raw(container)).with_polarity(Polarity::Head),
    ])
}

fn load(db: &InfiniteDb) {
    let session = db.open_session().unwrap();
    for i in 0..300u128 {
        let kind = if i % 3 == 0 { "contains" } else { "geometry" };
        db.assert_claim(&session, element(100 + i, kind, (i % 4) as u64, 7))
            .unwrap();
    }
    db.commit(&session).unwrap();
}

fn declare(db: &InfiniteDb, recipe: &IndexRecipe) {
    let session = db.open_session().unwrap();
    db.assert_claim(&session, recipe.claim(NodeId::from_raw(RECIPE), RECIPES))
        .unwrap();
    db.commit(&session).unwrap();
    settle(db);
}

fn settle(db: &InfiniteDb) {
    db.inner().wait_index_plan(Duration::from_secs(30)).unwrap();
    let status = db.inner().index_status();
    assert_eq!(status.built, status.declared, "{status:?}");
}

fn by_tag(db: &InfiniteDb, tag: TagId, value: u64) -> Vec<u128> {
    db.find_by_tag(SCOPE, None, tag, value, ReadView::Live)
        .into_iter()
        .map(|id| id.raw())
        .collect()
}

fn heads(db: &InfiniteDb, kind: Option<&str>) -> Result<usize, EngineError> {
    let kind = kind.map(Kind::new);
    Ok(db
        .incident(
            NodeId::from_raw(7),
            Some(Polarity::Head),
            kind.as_ref(),
            ReadView::Live,
        )?
        .len())
}

/// Every tag read the tests compare, as `(tag, value) -> ids`.
fn all_tag_reads(db: &InfiniteDb) -> Vec<Vec<u128>> {
    let mut out = Vec::new();
    for value in 0..4 {
        out.push(by_tag(db, STOREY, value));
    }
    for id in [100u128, 157, 399] {
        out.push(by_tag(db, STEP, id as u64));
    }
    out
}

#[test]
fn nothing_declared_indexes_everything() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    load(&db);
    let plan = db.inner().index_plan();
    assert_eq!(plan.recipes, 0);
    assert!(db.inner().tag_indexed(STEP) && db.inner().tag_indexed(STOREY));
    assert_eq!(heads(&db, None).unwrap(), 300);
}

#[test]
fn a_recipe_narrows_the_indexes_and_reads_stay_the_same() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    load(&db);
    let before = all_tag_reads(&db);
    assert_eq!(before[0].len(), 75);

    declare(
        &db,
        &IndexRecipe::new()
            .with_tags([STOREY])
            .with_reverse_kinds(["contains"]),
    );
    // Declared when the commit returns, built once the worker settles.
    let plan = db.inner().index_plan();
    assert_eq!(plan.recipes, 1);
    assert!(db.inner().tag_indexed(STOREY));
    assert!(!db.inner().tag_indexed(STEP));
    assert!(db.inner().reverse_indexed(&Kind::new("contains")));
    assert!(!db.inner().reverse_indexed(&Kind::new("geometry")));
    // A tag without an index is found by a scan: the same ids.
    assert_eq!(all_tag_reads(&db), before);
    assert_eq!(heads(&db, None).unwrap(), 100);
    assert!(matches!(
        heads(&db, Some("geometry")),
        Err(EngineError::KindNotIndexed { .. })
    ));

    // New claims follow the plan too.
    let session = db.open_session().unwrap();
    db.assert_claim(&session, element(900, "contains", 2, 7))
        .unwrap();
    db.assert_claim(&session, element(901, "geometry", 2, 7))
        .unwrap();
    db.commit(&session).unwrap();
    assert!(by_tag(&db, STOREY, 2).contains(&900));
    assert_eq!(by_tag(&db, STEP, 901), vec![901]);
    assert_eq!(heads(&db, None).unwrap(), 101);
}

#[test]
fn the_plan_lives_in_the_ledger_across_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let before;
    {
        let db = InfiniteDb::open(dir.path()).unwrap();
        load(&db);
        before = all_tag_reads(&db);
        declare(&db, &IndexRecipe::new().with_tags([STOREY]));
    }
    let db = InfiniteDb::open(dir.path()).unwrap();
    assert_eq!(db.inner().index_plan().recipes, 1);
    assert!(!db.inner().tag_indexed(STEP));
    // Declared reverse kinds: none, so incident has nothing.
    assert!(!db.inner().reverse_indexed(&Kind::new("contains")));
    assert_eq!(all_tag_reads(&db), before);
}

#[test]
fn a_stale_plan_cache_is_corrected_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let before;
    {
        let db = InfiniteDb::open(dir.path()).unwrap();
        load(&db);
        before = all_tag_reads(&db);
        declare(&db, &IndexRecipe::new().with_tags([STOREY]));
    }
    // The cache says "storey only"; make it say "nothing at all".
    let cache = dir.path().join("meta").join("index_plan.bin");
    assert!(cache.exists());
    std::fs::write(&cache, IndexRecipe::new().encode()).unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    assert!(db.inner().tag_indexed(STOREY));
    assert_eq!(all_tag_reads(&db), before);
}

#[test]
fn removing_the_last_recipe_indexes_everything_again() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    load(&db);
    declare(&db, &IndexRecipe::new().with_tags([STOREY]));
    assert!(!db.inner().tag_indexed(STEP));
    let session = db.open_session().unwrap();
    db.tombstone(
        &session,
        NodeId::from_raw(RECIPE),
        RECIPES,
        Kind::new(KIND_INDEX_RECIPE),
    )
    .unwrap();
    db.commit(&session).unwrap();
    settle(&db);
    assert_eq!(db.inner().index_plan().recipes, 0);
    assert!(db.inner().tag_indexed(STEP));
    assert_eq!(by_tag(&db, STEP, 157), vec![157]);
    assert_eq!(heads(&db, None).unwrap(), 300);
    assert!(!dir.path().join("meta").join("index_plan.bin").exists());
}

#[test]
fn recipes_add_up() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    load(&db);
    let session = db.open_session().unwrap();
    db.assert_claim(
        &session,
        IndexRecipe::new()
            .with_tags([STEP])
            .claim(NodeId::from_raw(1), RECIPES),
    )
    .unwrap();
    db.assert_claim(
        &session,
        IndexRecipe::new()
            .with_reverse_kinds(["geometry"])
            .claim(NodeId::from_raw(2), RECIPES),
    )
    .unwrap();
    db.commit(&session).unwrap();
    settle(&db);
    let plan = db.inner().index_plan();
    assert_eq!(plan.recipes, 2);
    assert!(db.inner().tag_indexed(STEP) && !db.inner().tag_indexed(STOREY));
    assert_eq!(plan.reverse, ReverseIndex::only(["geometry"]));
    assert_eq!(heads(&db, None).unwrap(), 200);
}

#[test]
fn a_malformed_recipe_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let bad = Claim::new(
        NodeId::from_raw(RECIPE),
        RevisionId::ZERO,
        SCOPE,
        Kind::new(KIND_INDEX_RECIPE),
    )
    .with_payload(b"not a recipe".to_vec());
    assert!(db.assert_claim(&session, bad).is_err());
}

fn live(db: &InfiniteDb, scope: SpaceId) -> Vec<u128> {
    db.inner()
        .live_ids(scope, None, ReadView::Live)
        .into_iter()
        .map(|id| id.raw())
        .collect()
}

#[test]
fn reads_are_the_same_while_a_plan_change_builds() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    load(&db);
    let tags = all_tag_reads(&db);
    let mut ids = live(&db, SCOPE);
    let session = db.open_session().unwrap();
    for (round, recipe) in [
        IndexRecipe::new().with_tags([STOREY]),
        IndexRecipe::new().with_scopes([SpaceId(5)]),
        IndexRecipe::everything(),
        IndexRecipe::new().with_tags([STEP]).with_scopes([SCOPE]),
    ]
    .into_iter()
    .enumerate()
    {
        db.assert_claim(&session, recipe.claim(NodeId::from_raw(RECIPE), RECIPES))
            .unwrap();
        db.commit(&session).unwrap();
        // No wait: whatever the worker has built so far, the answers match.
        assert_eq!(all_tag_reads(&db), tags, "round {round}");
        assert_eq!(live(&db, SCOPE), ids, "round {round}");
        // A commit during the change is seen at once and kept afterwards.
        let id = 5_000 + round as u128;
        db.assert_claim(&session, element(id, "contains", 9, 7))
            .unwrap();
        db.commit(&session).unwrap();
        ids.push(id);
        assert_eq!(by_tag(&db, STOREY, 9).last(), Some(&id), "round {round}");
    }
    settle(&db);
    assert_eq!(all_tag_reads(&db), tags);
    assert_eq!(by_tag(&db, STOREY, 9).len(), 4);
    assert_eq!(live(&db, SCOPE), ids);
}

#[test]
fn undeclared_scopes_are_scanned_with_the_same_answer() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    load(&db);
    let session = db.open_session().unwrap();
    let mut other = element(42, "geometry", 1, 7);
    other = Claim::new(
        other.id(),
        RevisionId::ZERO,
        SpaceId(2),
        Kind::new("geometry"),
    )
    .with_tags(other.tags().clone());
    db.assert_claim(&session, other).unwrap();
    db.commit(&session).unwrap();
    let before = (live(&db, SCOPE), live(&db, SpaceId(2)));
    let cut = db.seal(Duration::from_secs(5)).unwrap();
    let sealed_before = db
        .inner()
        .live_ids(SpaceId(2), None, ReadView::Sealed(&cut));

    declare(
        &db,
        &IndexRecipe::new().with_scopes([SCOPE]).with_all_tags(),
    );
    assert!(db.inner().scope_indexed(SCOPE));
    assert!(!db.inner().scope_indexed(SpaceId(2)));
    assert_eq!((live(&db, SCOPE), live(&db, SpaceId(2))), before);
    assert_eq!(
        db.inner()
            .live_ids(SpaceId(2), None, ReadView::Sealed(&cut)),
        sealed_before
    );
    assert_eq!(db.inner().query_cut(&cut).len(), 301);
}
